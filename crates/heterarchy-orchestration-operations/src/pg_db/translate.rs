//! Lexer-aware SQLite-to-PostgreSQL SQL translator for Operations queries.
//!
//! Preserves exact string literals, quoted identifiers, and comments while
//! translating SQLite positional parameters (`?1`, `?`), hex blob literals,
//! `zeroblob(N)`, `CAST(... AS BLOB)`, `IS`/`IS NOT` null-safe equality,
//! `INSERT OR IGNORE`, `json_each`+`unhex`, 2-arg scalar `MAX`/`MIN`,
//! unaliased `FROM (...)` subqueries, and `sqlite_schema`/`pragma_table_info`
//! metadata queries.

use std::fmt::Write as _;

use crate::pg_db::translate_ddl::{
    translate_alter_table, translate_create_table, translate_create_trigger, translate_drop_trigger,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TokenKind {
    Word,
    Number,
    StringLit,
    HexBlob,
    QuotedIdent,
    Param,
    Symbol,
    Whitespace,
    Comment,
}

#[derive(Debug, Clone)]
pub(crate) struct Token<'a> {
    pub(crate) kind: TokenKind,
    pub(crate) text: &'a str,
}

impl Token<'_> {
    pub(crate) fn is_word(&self, keyword: &str) -> bool {
        self.kind == TokenKind::Word && self.text.eq_ignore_ascii_case(keyword)
    }

    pub(crate) fn is_trivia(&self) -> bool {
        matches!(self.kind, TokenKind::Whitespace | TokenKind::Comment)
    }

    pub(crate) fn is_sym(&self, sym: &str) -> bool {
        self.kind == TokenKind::Symbol && self.text == sym
    }
}

/// Translate a single SQLite statement into PostgreSQL SQL.
#[must_use]
pub(crate) fn translate_statement(sql: &str) -> String {
    let tokens = tokenize(sql);
    let Some(first_idx) = next_non_trivia(&tokens, 0) else {
        return String::new();
    };
    if tokens[first_idx].is_word("PRAGMA") {
        return translate_pragma(&tokens, first_idx);
    }
    if tokens[first_idx].is_word("CREATE") {
        return translate_create(&tokens, first_idx);
    }
    if tokens[first_idx].is_word("ALTER") {
        return translate_alter_table(&tokens);
    }
    if tokens[first_idx].is_word("DROP")
        && let Some(second_idx) = next_non_trivia(&tokens, first_idx + 1)
        && tokens[second_idx].is_word("TRIGGER")
    {
        return translate_drop_trigger(&tokens, second_idx);
    }
    let mut state = TranslateState::default();
    translate_dml_slice(&tokens, &mut state)
}

/// Split a SQL batch into individual translated PostgreSQL statements,
/// preserving `CREATE TRIGGER ... BEGIN ... END` blocks intact.
#[must_use]
pub(crate) fn translate_batch(batch_sql: &str) -> Vec<String> {
    let raw_statements = split_statements(batch_sql);
    let mut out = Vec::with_capacity(raw_statements.len());
    for raw in raw_statements {
        let translated = translate_statement(&raw);
        let trimmed = translated.trim();
        if !trimmed.is_empty() {
            out.push(trimmed.to_owned());
        }
    }
    out
}

fn translate_create(tokens: &[Token<'_>], first_idx: usize) -> String {
    let Some(mut idx) = next_non_trivia(tokens, first_idx + 1) else {
        let mut state = TranslateState::default();
        return translate_dml_slice(tokens, &mut state);
    };
    if (tokens[idx].is_word("TEMP")
        || tokens[idx].is_word("TEMPORARY")
        || tokens[idx].is_word("UNIQUE"))
        && let Some(next) = next_non_trivia(tokens, idx + 1)
    {
        idx = next;
    }
    if tokens[idx].is_word("TABLE") {
        return translate_create_table(tokens);
    }
    if tokens[idx].is_word("TRIGGER") {
        return translate_create_trigger(tokens);
    }
    let mut state = TranslateState::default();
    translate_dml_slice(tokens, &mut state)
}

fn translate_pragma(tokens: &[Token<'_>], pragma_idx: usize) -> String {
    let Some(name_idx) = next_non_trivia(tokens, pragma_idx + 1) else {
        return String::new();
    };
    if tokens[name_idx].is_word("foreign_key_check") {
        return "SELECT 1 WHERE FALSE".to_owned();
    }
    // `PRAGMA foreign_keys = ON/OFF` etc. are no-ops in PostgreSQL where FKs
    // are always enforced.
    String::new()
}

pub(crate) fn split_statements(sql: &str) -> Vec<String> {
    let tokens = tokenize(sql);
    let mut statements = Vec::new();
    let mut current = String::new();
    let mut in_create_trigger = false;
    let mut begin_depth: usize = 0;

    let mut idx = 0;
    while idx < tokens.len() {
        let tok = &tokens[idx];
        if !in_create_trigger && tok.is_word("CREATE") {
            if let Some(next) = next_non_trivia(&tokens, idx + 1)
                && tokens[next].is_word("TRIGGER")
            {
                in_create_trigger = true;
            }
        } else if in_create_trigger && tok.is_word("BEGIN") {
            begin_depth += 1;
        } else if in_create_trigger && tok.is_word("END") && begin_depth > 0 {
            begin_depth -= 1;
            if begin_depth == 0 {
                in_create_trigger = false;
            }
        }

        if tok.is_sym(";") && !in_create_trigger && begin_depth == 0 {
            let trimmed = current.trim();
            if !trimmed.is_empty() {
                statements.push(trimmed.to_owned());
            }
            current.clear();
        } else {
            current.push_str(tok.text);
        }
        idx += 1;
    }
    let trimmed = current.trim();
    if !trimmed.is_empty() {
        statements.push(trimmed.to_owned());
    }
    statements
}

#[derive(Default)]
pub(crate) struct TranslateState {
    next_anon_param: usize,
    next_subquery_alias: usize,
}

impl TranslateState {
    fn alloc_param(&mut self) -> usize {
        self.next_anon_param += 1;
        self.next_anon_param
    }

    fn alloc_subquery_alias(&mut self) -> usize {
        self.next_subquery_alias += 1;
        self.next_subquery_alias
    }
}

pub(crate) fn translate_dml_slice(tokens: &[Token<'_>], state: &mut TranslateState) -> String {
    let mut out = String::with_capacity(tokens.iter().map(|t| t.text.len()).sum::<usize>() + 32);
    let mut append_on_conflict_nothing = false;
    let mut idx = 0;

    if let Some(first) = next_non_trivia(tokens, 0)
        && tokens[first].is_word("INSERT")
        && let Some(or_idx) = next_non_trivia(tokens, first + 1)
        && tokens[or_idx].is_word("OR")
        && let Some(ignore_idx) = next_non_trivia(tokens, or_idx + 1)
        && tokens[ignore_idx].is_word("IGNORE")
        && let Some(into_idx) = next_non_trivia(tokens, ignore_idx + 1)
        && tokens[into_idx].is_word("INTO")
    {
        for tok in &tokens[..=first] {
            out.push_str(tok.text);
        }
        out.push_str(" INTO");
        idx = into_idx + 1;
        append_on_conflict_nothing = true;
    }

    while idx < tokens.len() {
        if let Some(next_idx) = try_translate_special(tokens, idx, state, &mut out) {
            idx = next_idx;
            continue;
        }
        emit_default_token(&tokens[idx], state, &mut out);
        idx += 1;
    }

    if append_on_conflict_nothing {
        let trimmed_end = out.trim_end_matches(|ch: char| ch.is_whitespace() || ch == ';');
        let keep_len = trimmed_end.len();
        out.truncate(keep_len);
        out.push_str(" ON CONFLICT DO NOTHING");
    }
    out
}

fn try_translate_special(
    tokens: &[Token<'_>],
    idx: usize,
    state: &mut TranslateState,
    out: &mut String,
) -> Option<usize> {
    let tok = &tokens[idx];
    if tok.kind == TokenKind::HexBlob {
        emit_hex_blob(tok.text, out);
        return Some(idx + 1);
    }
    if tok.kind != TokenKind::Word {
        return None;
    }
    if tok.is_word("zeroblob") {
        return try_translate_zeroblob(tokens, idx, out);
    }
    if tok.is_word("instr") {
        return try_translate_instr_char0(tokens, idx, out);
    }
    if tok.is_word("typeof") {
        return try_translate_typeof_integer(tokens, idx, out);
    }
    if tok.is_word("length") {
        return try_translate_length_cast_blob(tokens, idx, state, out);
    }
    if tok.is_word("CAST") {
        return try_translate_cast_blob(tokens, idx, state, out);
    }
    if tok.is_word("unhex") {
        return try_translate_unhex(tokens, idx, state, out);
    }
    if tok.is_word("json_each") {
        return try_translate_json_each(tokens, idx, state, out);
    }
    if tok.is_word("MAX") || tok.is_word("MIN") {
        return try_translate_scalar_min_max(tokens, idx, state, out);
    }
    if tok.is_word("IS") {
        return try_translate_null_safe_is(tokens, idx, out);
    }
    if tok.is_word("FROM") || tok.is_word("JOIN") {
        return try_translate_from_or_join(tokens, idx, state, out);
    }
    None
}

fn emit_default_token(tok: &Token<'_>, state: &mut TranslateState, out: &mut String) {
    if tok.kind == TokenKind::Param {
        if tok.text == "?" {
            let num = state.alloc_param();
            let _ = write!(out, "${num}");
        } else if let Some(digits) = tok.text.strip_prefix('?') {
            out.push('$');
            out.push_str(digits);
        } else {
            out.push_str(tok.text);
        }
        return;
    }
    out.push_str(tok.text);
}

fn emit_hex_blob(text: &str, out: &mut String) {
    let hex = text
        .get(2..text.len().saturating_sub(1))
        .unwrap_or_default();
    out.push_str("'\\x");
    out.push_str(hex);
    out.push_str("'::bytea");
}

fn try_translate_zeroblob(tokens: &[Token<'_>], idx: usize, out: &mut String) -> Option<usize> {
    let open = next_non_trivia(tokens, idx + 1)?;
    if !tokens[open].is_sym("(") {
        return None;
    }
    let num_idx = next_non_trivia(tokens, open + 1)?;
    if tokens[num_idx].kind != TokenKind::Number {
        return None;
    }
    let count: usize = tokens[num_idx].text.parse().ok()?;
    let close = next_non_trivia(tokens, num_idx + 1)?;
    if !tokens[close].is_sym(")") {
        return None;
    }
    out.push_str("'\\x");
    for _ in 0..count {
        out.push_str("00");
    }
    out.push_str("'::bytea");
    Some(close + 1)
}

fn try_translate_instr_char0(tokens: &[Token<'_>], idx: usize, out: &mut String) -> Option<usize> {
    let open = next_non_trivia(tokens, idx + 1)?;
    if !tokens[open].is_sym("(") {
        return None;
    }
    let close = find_matching_paren(tokens, open)?;
    let args = split_top_level_commas(&tokens[open + 1..close]);
    if args.len() != 2 {
        return None;
    }
    let second = args[1];
    let c_idx = next_non_trivia(second, 0)?;
    if !second[c_idx].is_word("char") {
        return None;
    }
    let c_open = next_non_trivia(second, c_idx + 1)?;
    let c_arg = next_non_trivia(second, c_open + 1)?;
    let c_close = next_non_trivia(second, c_arg + 1)?;
    if second[c_open].is_sym("(")
        && second[c_arg].kind == TokenKind::Number
        && second[c_arg].text == "0"
        && second[c_close].is_sym(")")
    {
        out.push('0');
        return Some(close + 1);
    }
    None
}

fn try_translate_typeof_integer(
    tokens: &[Token<'_>],
    idx: usize,
    out: &mut String,
) -> Option<usize> {
    let open = next_non_trivia(tokens, idx + 1)?;
    if !tokens[open].is_sym("(") {
        return None;
    }
    let close = find_matching_paren(tokens, open)?;
    let eq_idx = next_non_trivia(tokens, close + 1)?;
    if !tokens[eq_idx].is_sym("=") {
        return None;
    }
    let lit_idx = next_non_trivia(tokens, eq_idx + 1)?;
    if tokens[lit_idx].kind == TokenKind::StringLit
        && tokens[lit_idx].text.eq_ignore_ascii_case("'integer'")
    {
        out.push_str("TRUE");
        return Some(lit_idx + 1);
    }
    None
}

fn try_translate_length_cast_blob(
    tokens: &[Token<'_>],
    idx: usize,
    state: &mut TranslateState,
    out: &mut String,
) -> Option<usize> {
    let open = next_non_trivia(tokens, idx + 1)?;
    if !tokens[open].is_sym("(") {
        return None;
    }
    let close = find_matching_paren(tokens, open)?;
    let inner = &tokens[open + 1..close];
    let cast_idx = next_non_trivia(inner, 0)?;
    if !inner[cast_idx].is_word("CAST") {
        return None;
    }
    let cast_open = next_non_trivia(inner, cast_idx + 1)?;
    if !inner[cast_open].is_sym("(") {
        return None;
    }
    let cast_close = find_matching_paren(inner, cast_open)?;
    if next_non_trivia(inner, cast_close + 1).is_some() {
        return None;
    }
    let expr_slice = strip_as_blob(&inner[cast_open + 1..cast_close])?;
    let translated = translate_dml_slice(expr_slice, state);
    out.push_str("octet_length(");
    out.push_str(translated.trim());
    out.push(')');
    Some(close + 1)
}

fn try_translate_cast_blob(
    tokens: &[Token<'_>],
    idx: usize,
    state: &mut TranslateState,
    out: &mut String,
) -> Option<usize> {
    let open = next_non_trivia(tokens, idx + 1)?;
    if !tokens[open].is_sym("(") {
        return None;
    }
    let close = find_matching_paren(tokens, open)?;
    let expr_slice = strip_as_blob(&tokens[open + 1..close])?;
    let first = next_non_trivia(expr_slice, 0);
    let is_null_only = first.is_some_and(|i| {
        expr_slice[i].is_word("NULL") && next_non_trivia(expr_slice, i + 1).is_none()
    });
    if is_null_only {
        out.push_str("CAST(NULL AS BYTEA)");
        return Some(close + 1);
    }
    let translated = translate_dml_slice(expr_slice, state);
    out.push_str("convert_to(");
    out.push_str(translated.trim());
    out.push_str(",'UTF8')");
    Some(close + 1)
}

fn strip_as_blob<'a>(slice: &'a [Token<'a>]) -> Option<&'a [Token<'a>]> {
    let last_idx = prev_non_trivia(slice, slice.len())?;
    if !slice[last_idx].is_word("BLOB") {
        return None;
    }
    let as_idx = prev_non_trivia(slice, last_idx)?;
    if !slice[as_idx].is_word("AS") {
        return None;
    }
    Some(&slice[..as_idx])
}

fn try_translate_unhex(
    tokens: &[Token<'_>],
    idx: usize,
    state: &mut TranslateState,
    out: &mut String,
) -> Option<usize> {
    let open = next_non_trivia(tokens, idx + 1)?;
    if !tokens[open].is_sym("(") {
        return None;
    }
    let close = find_matching_paren(tokens, open)?;
    let translated = translate_dml_slice(&tokens[open + 1..close], state);
    out.push_str("decode(");
    out.push_str(translated.trim());
    out.push_str(",'hex')");
    Some(close + 1)
}

fn try_translate_json_each(
    tokens: &[Token<'_>],
    idx: usize,
    state: &mut TranslateState,
    out: &mut String,
) -> Option<usize> {
    let open = next_non_trivia(tokens, idx + 1)?;
    if !tokens[open].is_sym("(") {
        return None;
    }
    let close = find_matching_paren(tokens, open)?;
    let translated = translate_dml_slice(&tokens[open + 1..close], state);
    out.push_str("jsonb_array_elements_text(CAST(");
    out.push_str(translated.trim());
    out.push_str(" AS TEXT)::jsonb) AS value");
    Some(close + 1)
}

fn try_translate_scalar_min_max(
    tokens: &[Token<'_>],
    idx: usize,
    state: &mut TranslateState,
    out: &mut String,
) -> Option<usize> {
    let open = next_non_trivia(tokens, idx + 1)?;
    if !tokens[open].is_sym("(") {
        return None;
    }
    let close = find_matching_paren(tokens, open)?;
    let args = split_top_level_commas(&tokens[open + 1..close]);
    if args.len() < 2 {
        return None;
    }
    let pg_fn = if tokens[idx].is_word("MAX") {
        "GREATEST"
    } else {
        "LEAST"
    };
    out.push_str(pg_fn);
    out.push('(');
    for (pos, arg) in args.iter().enumerate() {
        if pos > 0 {
            out.push(',');
        }
        out.push_str(translate_dml_slice(arg, state).trim());
    }
    out.push(')');
    Some(close + 1)
}

fn try_translate_null_safe_is(tokens: &[Token<'_>], idx: usize, out: &mut String) -> Option<usize> {
    let next = next_non_trivia(tokens, idx + 1)?;
    if tokens[next].is_word("NULL")
        || tokens[next].is_word("TRUE")
        || tokens[next].is_word("FALSE")
        || tokens[next].is_word("UNKNOWN")
        || tokens[next].is_word("DISTINCT")
    {
        return None;
    }
    if tokens[next].is_word("NOT") {
        let after_not = next_non_trivia(tokens, next + 1)?;
        if tokens[after_not].is_word("NULL")
            || tokens[after_not].is_word("TRUE")
            || tokens[after_not].is_word("FALSE")
            || tokens[after_not].is_word("UNKNOWN")
            || tokens[after_not].is_word("DISTINCT")
        {
            return None;
        }
        out.push_str("IS DISTINCT FROM");
        return Some(next + 1);
    }
    out.push_str("IS NOT DISTINCT FROM");
    Some(idx + 1)
}

fn try_translate_from_or_join(
    tokens: &[Token<'_>],
    idx: usize,
    state: &mut TranslateState,
    out: &mut String,
) -> Option<usize> {
    let target = next_non_trivia(tokens, idx + 1)?;
    if tokens[target].is_word("sqlite_schema") || tokens[target].is_word("sqlite_master") {
        for tok in &tokens[idx..target] {
            out.push_str(tok.text);
        }
        emit_sqlite_schema_subquery(out, needs_implicit_alias(tokens, target + 1));
        return Some(target + 1);
    }
    if tokens[target].is_word("pragma_table_info") {
        return try_translate_pragma_table_info(tokens, idx, target, out);
    }
    if !tokens[target].is_sym("(") {
        return None;
    }
    let close = find_matching_paren(tokens, target)?;
    let inner_first = next_non_trivia(tokens, target + 1)?;
    if !tokens[inner_first].is_word("SELECT") && !tokens[inner_first].is_word("WITH") {
        return None;
    }
    for tok in &tokens[idx..=target] {
        out.push_str(tok.text);
    }
    let inner_sql = translate_dml_slice(&tokens[target + 1..close], state);
    out.push_str(&inner_sql);
    out.push(')');
    if needs_implicit_alias(tokens, close + 1) {
        let alias_id = state.alloc_subquery_alias();
        let _ = write!(out, " AS _pg_sub_{alias_id}");
    }
    Some(close + 1)
}

fn try_translate_pragma_table_info(
    tokens: &[Token<'_>],
    from_idx: usize,
    target_idx: usize,
    out: &mut String,
) -> Option<usize> {
    let open = next_non_trivia(tokens, target_idx + 1)?;
    if !tokens[open].is_sym("(") {
        return None;
    }
    let tbl_idx = next_non_trivia(tokens, open + 1)?;
    if tokens[tbl_idx].kind != TokenKind::StringLit {
        return None;
    }
    let close = next_non_trivia(tokens, tbl_idx + 1)?;
    if !tokens[close].is_sym(")") {
        return None;
    }
    for tok in &tokens[from_idx..target_idx] {
        out.push_str(tok.text);
    }
    out.push_str(
        "(SELECT column_name::text AS name FROM information_schema.columns \
         WHERE table_schema=current_schema() AND table_name=",
    );
    out.push_str(tokens[tbl_idx].text);
    out.push(')');
    if needs_implicit_alias(tokens, close + 1) {
        out.push_str(" AS pragma_table_info");
    }
    Some(close + 1)
}

fn emit_sqlite_schema_subquery(out: &mut String, emit_alias: bool) {
    out.push_str(
        "(SELECT 'table'::text AS type,tablename::text AS name,tablename::text AS tbl_name,\
         ''::text AS sql FROM pg_catalog.pg_tables WHERE schemaname=current_schema() \
         UNION ALL \
         SELECT 'index'::text AS type,i.relname::text AS name,t.relname::text AS tbl_name,\
         pg_catalog.pg_get_indexdef(ix.indexrelid)::text AS sql \
         FROM pg_catalog.pg_index ix \
         JOIN pg_catalog.pg_class i ON i.oid=ix.indexrelid \
         JOIN pg_catalog.pg_class t ON t.oid=ix.indrelid \
         JOIN pg_catalog.pg_namespace n ON n.oid=i.relnamespace \
         LEFT JOIN pg_catalog.pg_constraint con ON con.conindid=ix.indexrelid \
         WHERE n.nspname=current_schema() AND con.oid IS NULL \
         UNION ALL \
         SELECT 'trigger'::text AS type,tg.tgname::text AS name,c.relname::text AS tbl_name,\
         pg_catalog.pg_get_triggerdef(tg.oid)::text AS sql \
         FROM pg_catalog.pg_trigger tg \
         JOIN pg_catalog.pg_class c ON c.oid=tg.tgrelid \
         JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace \
         WHERE n.nspname=current_schema() AND NOT tg.tgisinternal)",
    );
    if emit_alias {
        out.push_str(" AS sqlite_schema");
    }
}

fn needs_implicit_alias(tokens: &[Token<'_>], after_idx: usize) -> bool {
    let Some(next) = next_non_trivia(tokens, after_idx) else {
        return true;
    };
    let tok = &tokens[next];
    if tok.kind == TokenKind::Symbol {
        return matches!(tok.text, ")" | "," | ";");
    }
    if tok.kind != TokenKind::Word {
        return false;
    }
    [
        "WHERE",
        "GROUP",
        "ORDER",
        "LIMIT",
        "OFFSET",
        "HAVING",
        "UNION",
        "INTERSECT",
        "EXCEPT",
        "ON",
        "USING",
        "JOIN",
        "INNER",
        "LEFT",
        "RIGHT",
        "FULL",
        "CROSS",
        "NATURAL",
    ]
    .iter()
    .any(|kw| tok.is_word(kw))
}

pub(crate) fn next_non_trivia(tokens: &[Token<'_>], start: usize) -> Option<usize> {
    (start..tokens.len()).find(|&idx| !tokens[idx].is_trivia())
}

pub(crate) fn prev_non_trivia(tokens: &[Token<'_>], end_exclusive: usize) -> Option<usize> {
    (0..end_exclusive)
        .rev()
        .find(|&idx| !tokens[idx].is_trivia())
}

pub(crate) fn find_matching_paren(tokens: &[Token<'_>], open_idx: usize) -> Option<usize> {
    let mut depth: usize = 0;
    for (idx, tok) in tokens.iter().enumerate().skip(open_idx) {
        if tok.is_sym("(") {
            depth += 1;
        } else if tok.is_sym(")") {
            depth = depth.saturating_sub(1);
            if depth == 0 {
                return Some(idx);
            }
        }
    }
    None
}

pub(crate) fn split_top_level_commas<'a>(slice: &'a [Token<'a>]) -> Vec<&'a [Token<'a>]> {
    let mut parts = Vec::new();
    let mut depth: usize = 0;
    let mut start = 0;
    for (idx, tok) in slice.iter().enumerate() {
        if tok.is_sym("(") {
            depth += 1;
        } else if tok.is_sym(")") {
            depth = depth.saturating_sub(1);
        } else if tok.is_sym(",") && depth == 0 {
            parts.push(&slice[start..idx]);
            start = idx + 1;
        }
    }
    parts.push(&slice[start..]);
    parts
}

pub(crate) fn tokenize(sql: &str) -> Vec<Token<'_>> {
    let bytes = sql.as_bytes();
    let mut tokens = Vec::new();
    let mut pos = 0;
    while pos < bytes.len() {
        let (kind, end) = scan_next_token(sql, bytes, pos);
        tokens.push(Token {
            kind,
            text: &sql[pos..end],
        });
        pos = end;
    }
    tokens
}

fn scan_next_token(sql: &str, bytes: &[u8], pos: usize) -> (TokenKind, usize) {
    let ch = bytes[pos];
    if ch.is_ascii_whitespace() {
        let end = advance_while(bytes, pos, |b| b.is_ascii_whitespace());
        return (TokenKind::Whitespace, end);
    }
    if ch == b'-' && bytes.get(pos + 1) == Some(&b'-') {
        let end = advance_while(bytes, pos + 2, |b| b != b'\n');
        return (TokenKind::Comment, end);
    }
    if ch == b'/' && bytes.get(pos + 1) == Some(&b'*') {
        return (TokenKind::Comment, scan_block_comment(bytes, pos + 2));
    }
    if (ch == b'x' || ch == b'X') && bytes.get(pos + 1) == Some(&b'\'') {
        return (TokenKind::HexBlob, scan_quoted(bytes, pos + 1, b'\''));
    }
    if ch == b'\'' {
        return (TokenKind::StringLit, scan_quoted(bytes, pos, b'\''));
    }
    if ch == b'"' {
        return (TokenKind::QuotedIdent, scan_quoted(bytes, pos, b'"'));
    }
    if ch == b'?' {
        let end = advance_while(bytes, pos + 1, |b| b.is_ascii_digit());
        return (TokenKind::Param, end);
    }
    if ch.is_ascii_digit() {
        let end = advance_while(bytes, pos, |b| b.is_ascii_digit());
        return (TokenKind::Number, end);
    }
    if ch.is_ascii_alphabetic() || ch == b'_' {
        let end = advance_while(bytes, pos, |b| b.is_ascii_alphanumeric() || b == b'_');
        return (TokenKind::Word, end);
    }
    if let Some(ch_char) = sql[pos..].chars().next() {
        return (TokenKind::Symbol, pos + ch_char.len_utf8());
    }
    (TokenKind::Symbol, pos + 1)
}

fn advance_while(bytes: &[u8], mut pos: usize, pred: impl Fn(u8) -> bool) -> usize {
    while pos < bytes.len() && pred(bytes[pos]) {
        pos += 1;
    }
    pos
}

fn scan_quoted(bytes: &[u8], start: usize, quote: u8) -> usize {
    let mut pos = start + 1;
    while pos < bytes.len() {
        if bytes[pos] == quote {
            if bytes.get(pos + 1) == Some(&quote) {
                pos += 2;
                continue;
            }
            return pos + 1;
        }
        pos += 1;
    }
    bytes.len()
}

fn scan_block_comment(bytes: &[u8], mut pos: usize) -> usize {
    while pos + 1 < bytes.len() {
        if bytes[pos] == b'*' && bytes[pos + 1] == b'/' {
            return pos + 2;
        }
        pos += 1;
    }
    bytes.len()
}
