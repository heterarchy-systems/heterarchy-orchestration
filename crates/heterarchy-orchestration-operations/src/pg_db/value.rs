//! Parameter encoding, dynamic `Value` support, and PostgreSQL row decoding.

use std::error::Error as StdError;
use std::fmt;

use postgres::types::{FromSql, ToSql, Type as PgType, accepts};

use crate::pg_db::error::Error;

/// Dynamic SQL value types matching the storage boundary contract.
pub mod types {
    /// Column or value storage class.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Type {
        /// SQL `NULL`.
        Null,
        /// 64-bit signed integer.
        Integer,
        /// 64-bit floating point number.
        Real,
        /// UTF-8 text.
        Text,
        /// Raw binary byte array.
        Blob,
    }

    /// Owned dynamic SQL value for heterogeneous queries and migration fixtures.
    #[derive(Debug, Clone, PartialEq)]
    pub enum Value {
        /// SQL `NULL`.
        Null,
        /// 64-bit signed integer.
        Integer(i64),
        /// 64-bit floating point number.
        Real(f64),
        /// UTF-8 text.
        Text(String),
        /// Raw binary byte array.
        Blob(Vec<u8>),
    }
}

use types::{Type, Value};

/// Owned parameter value sent across the `PgWorker` channel.
#[derive(Debug, Clone)]
pub enum PgParam {
    /// SQL `NULL` with optional PostgreSQL type hint from the Rust static type.
    Null(Option<PgType>),
    /// 64-bit signed integer.
    Int(i64),
    /// 64-bit floating point value.
    Float(f64),
    /// UTF-8 text value.
    Text(String),
    /// Raw binary bytes.
    Blob(Vec<u8>),
    /// Boolean flag (binds as `INT8` `0`/`1` or `BOOL` according to target PG type).
    Bool(bool),
}

impl PgParam {
    /// Best PostgreSQL parameter type hint when `prepare` reports `42P08`
    /// (`INDETERMINATE_DATATYPE`).
    #[must_use]
    pub(crate) fn inferred_pg_type(&self) -> PgType {
        match self {
            Self::Null(Some(ty)) => ty.clone(),
            Self::Null(None) | Self::Text(_) => PgType::TEXT,
            Self::Int(_) | Self::Bool(_) => PgType::INT8,
            Self::Float(_) => PgType::FLOAT8,
            Self::Blob(_) => PgType::BYTEA,
        }
    }
}

/// Owned cell value returned across the `PgWorker` channel.
#[derive(Debug, Clone)]
pub enum PgCell {
    /// SQL `NULL`.
    Null,
    /// 64-bit signed integer.
    Int(i64),
    /// 64-bit floating point value.
    Float(f64),
    /// UTF-8 text.
    Text(String),
    /// Raw bytes.
    Blob(Vec<u8>),
    /// Boolean flag.
    Bool(bool),
}

/// A single row materialized from PostgreSQL.
#[derive(Debug, Clone)]
pub struct Row<'stmt> {
    column_names: Vec<String>,
    cells: Vec<PgCell>,
    _marker: std::marker::PhantomData<&'stmt ()>,
}

impl Row<'_> {
    pub(crate) fn from_pg_row(row: &postgres::Row) -> Result<Self, Error> {
        let mut column_names = Vec::with_capacity(row.len());
        let mut cells = Vec::with_capacity(row.len());
        for index in 0..row.len() {
            let column = &row.columns()[index];
            column_names.push(column.name().to_owned());
            let cell = extract_pg_cell(row, index, column.type_())?;
            cells.push(cell);
        }
        Ok(Self {
            column_names,
            cells,
            _marker: std::marker::PhantomData,
        })
    }

    /// Decode column `idx` into `T`.
    ///
    /// # Errors
    /// Returns [`Error::FromSqlConversionFailure`] if `idx` is out of bounds or
    /// the column value cannot be converted to `T`.
    pub fn get<I: RowIndex, T: FromPgCell>(&self, idx: I) -> Result<T, Error> {
        let index = idx.resolve(&self.column_names).ok_or_else(|| {
            Error::FromSqlConversionFailure(
                0,
                Type::Null,
                Box::new(SimpleDecodeError("column index or name not found")),
            )
        })?;
        let cell = self.cells.get(index).ok_or_else(|| {
            Error::FromSqlConversionFailure(
                index,
                Type::Null,
                Box::new(SimpleDecodeError("column index out of bounds")),
            )
        })?;
        T::from_cell(cell, index)
    }

    /// Number of columns in this row.
    #[must_use]
    pub fn column_count(&self) -> usize {
        self.cells.len()
    }
}

impl<'stmt> AsRef<Row<'stmt>> for Row<'stmt> {
    fn as_ref(&self) -> &Row<'stmt> {
        self
    }
}

/// Column index trait supporting zero-based `usize` offsets and column names.
pub trait RowIndex {
    /// Resolve this index against a row's column names.
    fn resolve(self, column_names: &[String]) -> Option<usize>;
}

impl RowIndex for usize {
    fn resolve(self, _column_names: &[String]) -> Option<usize> {
        Some(self)
    }
}

impl RowIndex for &str {
    fn resolve(self, column_names: &[String]) -> Option<usize> {
        column_names
            .iter()
            .position(|name| name.eq_ignore_ascii_case(self))
    }
}

/// Conversion from an owned [`PgCell`] into a Rust value.
pub trait FromPgCell: Sized {
    /// Decode `cell` at column `index`.
    ///
    /// # Errors
    /// Returns [`Error::FromSqlConversionFailure`] on type or range mismatch.
    fn from_cell(cell: &PgCell, index: usize) -> Result<Self, Error>;
}

impl FromPgCell for i64 {
    fn from_cell(cell: &PgCell, index: usize) -> Result<Self, Error> {
        match cell {
            PgCell::Int(value) => Ok(*value),
            PgCell::Bool(value) => Ok(Self::from(*value)),
            other => Err(decode_mismatch(index, Type::Integer, other)),
        }
    }
}

impl FromPgCell for i32 {
    fn from_cell(cell: &PgCell, index: usize) -> Result<Self, Error> {
        let value = i64::from_cell(cell, index)?;
        Self::try_from(value)
            .map_err(|error| Error::FromSqlConversionFailure(index, Type::Integer, Box::new(error)))
    }
}

impl FromPgCell for u32 {
    fn from_cell(cell: &PgCell, index: usize) -> Result<Self, Error> {
        let value = i64::from_cell(cell, index)?;
        Self::try_from(value)
            .map_err(|error| Error::FromSqlConversionFailure(index, Type::Integer, Box::new(error)))
    }
}

impl FromPgCell for u64 {
    fn from_cell(cell: &PgCell, index: usize) -> Result<Self, Error> {
        let value = i64::from_cell(cell, index)?;
        Self::try_from(value)
            .map_err(|error| Error::FromSqlConversionFailure(index, Type::Integer, Box::new(error)))
    }
}

impl FromPgCell for usize {
    fn from_cell(cell: &PgCell, index: usize) -> Result<Self, Error> {
        let value = i64::from_cell(cell, index)?;
        Self::try_from(value)
            .map_err(|error| Error::FromSqlConversionFailure(index, Type::Integer, Box::new(error)))
    }
}

impl FromPgCell for f64 {
    fn from_cell(cell: &PgCell, index: usize) -> Result<Self, Error> {
        match cell {
            PgCell::Float(value) => Ok(*value),
            PgCell::Int(value) =>
            {
                #[allow(clippy::cast_precision_loss)]
                Ok(*value as Self)
            }
            other => Err(decode_mismatch(index, Type::Real, other)),
        }
    }
}

impl FromPgCell for bool {
    fn from_cell(cell: &PgCell, index: usize) -> Result<Self, Error> {
        match cell {
            PgCell::Bool(value) => Ok(*value),
            PgCell::Int(0) => Ok(false),
            PgCell::Int(1) => Ok(true),
            other => Err(decode_mismatch(index, Type::Integer, other)),
        }
    }
}

impl FromPgCell for String {
    fn from_cell(cell: &PgCell, index: usize) -> Result<Self, Error> {
        match cell {
            PgCell::Text(value) => Ok(value.clone()),
            other => Err(decode_mismatch(index, Type::Text, other)),
        }
    }
}

impl FromPgCell for Vec<u8> {
    fn from_cell(cell: &PgCell, index: usize) -> Result<Self, Error> {
        match cell {
            PgCell::Blob(value) => Ok(value.clone()),
            PgCell::Text(value) => Ok(value.as_bytes().to_vec()),
            other => Err(decode_mismatch(index, Type::Blob, other)),
        }
    }
}

impl FromPgCell for Value {
    fn from_cell(cell: &PgCell, _index: usize) -> Result<Self, Error> {
        Ok(match cell {
            PgCell::Null => Self::Null,
            PgCell::Int(value) => Self::Integer(*value),
            PgCell::Float(value) => Self::Real(*value),
            PgCell::Text(value) => Self::Text(value.clone()),
            PgCell::Blob(value) => Self::Blob(value.clone()),
            PgCell::Bool(value) => Self::Integer(i64::from(*value)),
        })
    }
}

impl<T: FromPgCell> FromPgCell for Option<T> {
    fn from_cell(cell: &PgCell, index: usize) -> Result<Self, Error> {
        match cell {
            PgCell::Null => Ok(None),
            other => T::from_cell(other, index).map(Some),
        }
    }
}

/// Conversion from a Rust value into a [`PgParam`].
pub trait ToPgParam {
    /// Encode `self` as an owned [`PgParam`].
    ///
    /// # Errors
    /// Returns [`Error::ToSqlConversionFailure`] on range overflow.
    fn to_pg_param(&self) -> Result<PgParam, Error>;

    /// Optional PostgreSQL type hint for `Option::<Self>::None`.
    #[must_use]
    fn null_pg_type() -> Option<PgType>
    where
        Self: Sized,
    {
        None
    }
}

impl ToPgParam for PgParam {
    fn to_pg_param(&self) -> Result<PgParam, Error> {
        Ok(self.clone())
    }
}

impl ToPgParam for i64 {
    fn to_pg_param(&self) -> Result<PgParam, Error> {
        Ok(PgParam::Int(*self))
    }

    fn null_pg_type() -> Option<PgType> {
        Some(PgType::INT8)
    }
}

impl ToPgParam for i32 {
    fn to_pg_param(&self) -> Result<PgParam, Error> {
        Ok(PgParam::Int(i64::from(*self)))
    }

    fn null_pg_type() -> Option<PgType> {
        Some(PgType::INT4)
    }
}

impl ToPgParam for u32 {
    fn to_pg_param(&self) -> Result<PgParam, Error> {
        Ok(PgParam::Int(i64::from(*self)))
    }

    fn null_pg_type() -> Option<PgType> {
        Some(PgType::INT8)
    }
}

impl ToPgParam for u16 {
    fn to_pg_param(&self) -> Result<PgParam, Error> {
        Ok(PgParam::Int(i64::from(*self)))
    }

    fn null_pg_type() -> Option<PgType> {
        Some(PgType::INT8)
    }
}

impl ToPgParam for u8 {
    fn to_pg_param(&self) -> Result<PgParam, Error> {
        Ok(PgParam::Int(i64::from(*self)))
    }

    fn null_pg_type() -> Option<PgType> {
        Some(PgType::INT8)
    }
}

impl ToPgParam for u64 {
    fn to_pg_param(&self) -> Result<PgParam, Error> {
        i64::try_from(*self)
            .map(PgParam::Int)
            .map_err(|error| Error::ToSqlConversionFailure(Box::new(error)))
    }

    fn null_pg_type() -> Option<PgType> {
        Some(PgType::INT8)
    }
}

impl ToPgParam for usize {
    fn to_pg_param(&self) -> Result<PgParam, Error> {
        i64::try_from(*self)
            .map(PgParam::Int)
            .map_err(|error| Error::ToSqlConversionFailure(Box::new(error)))
    }

    fn null_pg_type() -> Option<PgType> {
        Some(PgType::INT8)
    }
}

impl ToPgParam for isize {
    fn to_pg_param(&self) -> Result<PgParam, Error> {
        i64::try_from(*self)
            .map(PgParam::Int)
            .map_err(|error| Error::ToSqlConversionFailure(Box::new(error)))
    }

    fn null_pg_type() -> Option<PgType> {
        Some(PgType::INT8)
    }
}

impl ToPgParam for f64 {
    fn to_pg_param(&self) -> Result<PgParam, Error> {
        Ok(PgParam::Float(*self))
    }

    fn null_pg_type() -> Option<PgType> {
        Some(PgType::FLOAT8)
    }
}

impl ToPgParam for bool {
    fn to_pg_param(&self) -> Result<PgParam, Error> {
        Ok(PgParam::Bool(*self))
    }

    fn null_pg_type() -> Option<PgType> {
        Some(PgType::INT8)
    }
}

impl ToPgParam for str {
    fn to_pg_param(&self) -> Result<PgParam, Error> {
        Ok(PgParam::Text(self.to_owned()))
    }
}

impl ToPgParam for String {
    fn to_pg_param(&self) -> Result<PgParam, Error> {
        Ok(PgParam::Text(self.clone()))
    }

    fn null_pg_type() -> Option<PgType> {
        Some(PgType::TEXT)
    }
}

impl ToPgParam for [u8] {
    fn to_pg_param(&self) -> Result<PgParam, Error> {
        Ok(PgParam::Blob(self.to_vec()))
    }
}

impl ToPgParam for Vec<u8> {
    fn to_pg_param(&self) -> Result<PgParam, Error> {
        Ok(PgParam::Blob(self.clone()))
    }

    fn null_pg_type() -> Option<PgType> {
        Some(PgType::BYTEA)
    }
}

impl<const N: usize> ToPgParam for [u8; N] {
    fn to_pg_param(&self) -> Result<PgParam, Error> {
        Ok(PgParam::Blob(self.to_vec()))
    }

    fn null_pg_type() -> Option<PgType> {
        Some(PgType::BYTEA)
    }
}

impl ToPgParam for Value {
    fn to_pg_param(&self) -> Result<PgParam, Error> {
        Ok(match self {
            Self::Null => PgParam::Null(None),
            Self::Integer(value) => PgParam::Int(*value),
            Self::Real(value) => PgParam::Float(*value),
            Self::Text(value) => PgParam::Text(value.clone()),
            Self::Blob(value) => PgParam::Blob(value.clone()),
        })
    }
}

impl ToPgParam for &str {
    fn to_pg_param(&self) -> Result<PgParam, Error> {
        Ok(PgParam::Text((*self).to_owned()))
    }

    fn null_pg_type() -> Option<PgType> {
        Some(PgType::TEXT)
    }
}

impl ToPgParam for &[u8] {
    fn to_pg_param(&self) -> Result<PgParam, Error> {
        Ok(PgParam::Blob((*self).to_vec()))
    }

    fn null_pg_type() -> Option<PgType> {
        Some(PgType::BYTEA)
    }
}

impl<T: ToPgParam> ToPgParam for &T {
    fn to_pg_param(&self) -> Result<PgParam, Error> {
        (**self).to_pg_param()
    }

    fn null_pg_type() -> Option<PgType> {
        T::null_pg_type()
    }
}

impl<T: ToPgParam> ToPgParam for Option<T> {
    fn to_pg_param(&self) -> Result<PgParam, Error> {
        match self {
            Some(value) => value.to_pg_param(),
            None => Ok(PgParam::Null(T::null_pg_type())),
        }
    }

    fn null_pg_type() -> Option<PgType> {
        T::null_pg_type()
    }
}

/// Parameter list abstraction matching `rusqlite::Params`.
pub trait Params {
    /// Materialize all positional parameters into an owned vector.
    ///
    /// # Errors
    /// Propagates any parameter encoding error.
    fn to_pg_params(self) -> Result<Vec<PgParam>, Error>;
}

impl Params for () {
    fn to_pg_params(self) -> Result<Vec<PgParam>, Error> {
        Ok(Vec::new())
    }
}

impl Params for [&dyn ToPgParam; 0] {
    fn to_pg_params(self) -> Result<Vec<PgParam>, Error> {
        Ok(Vec::new())
    }
}

impl Params for &[&dyn ToPgParam] {
    fn to_pg_params(self) -> Result<Vec<PgParam>, Error> {
        let mut out = Vec::with_capacity(self.len());
        for item in self {
            out.push(item.to_pg_param()?);
        }
        Ok(out)
    }
}

macro_rules! impl_params_array {
    ($($len:literal),+ $(,)?) => {
        $(
            impl<T: ToPgParam> Params for [T; $len] {
                fn to_pg_params(self) -> Result<Vec<PgParam>, Error> {
                    let mut out = Vec::with_capacity($len);
                    for item in &self {
                        out.push(item.to_pg_param()?);
                    }
                    Ok(out)
                }
            }

            impl<T: ToPgParam + ?Sized> Params for &[&T; $len] {
                fn to_pg_params(self) -> Result<Vec<PgParam>, Error> {
                    let mut out = Vec::with_capacity($len);
                    for item in self {
                        out.push(item.to_pg_param()?);
                    }
                    Ok(out)
                }
            }
        )+
    };
}

impl_params_array!(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16);

impl Params for Vec<PgParam> {
    fn to_pg_params(self) -> Result<Vec<PgParam>, Error> {
        Ok(self)
    }
}

/// Iterator adapter matching `rusqlite::params_from_iter`.
#[derive(Debug, Clone)]
pub struct ParamsFromIter<I>(I);

/// Wrap any iterator of `ToPgParam` items as query [`Params`].
#[must_use]
pub fn params_from_iter<I, T>(iter: I) -> ParamsFromIter<I>
where
    I: IntoIterator<Item = T>,
    T: ToPgParam,
{
    ParamsFromIter(iter)
}

impl<I, T> Params for ParamsFromIter<I>
where
    I: IntoIterator<Item = T>,
    T: ToPgParam,
{
    fn to_pg_params(self) -> Result<Vec<PgParam>, Error> {
        self.0.into_iter().map(|item| item.to_pg_param()).collect()
    }
}

/// Construct heterogeneous parameter slices matching `rusqlite::params!`.
#[macro_export]
macro_rules! pg_params {
    () => {
        &[] as &[&dyn $crate::pg_db::ToPgParam]
    };
    ($($param:expr),+ $(,)?) => {
        &[$(&$param as &dyn $crate::pg_db::ToPgParam),+] as &[&dyn $crate::pg_db::ToPgParam]
    };
}

/// Bind typed PostgreSQL parameters matched against a prepared statement's
/// inferred parameter OIDs.
pub(crate) fn bind_params_for_statement(
    expected_types: &[PgType],
    params: &[PgParam],
) -> Result<Vec<Box<dyn ToSql + Sync>>, Error> {
    let mut bound: Vec<Box<dyn ToSql + Sync>> = Vec::with_capacity(params.len());
    for (index, param) in params.iter().enumerate() {
        let target = expected_types.get(index);
        bound.push(bind_single_param(param, target)?);
    }
    Ok(bound)
}

fn bind_single_param(
    param: &PgParam,
    target: Option<&PgType>,
) -> Result<Box<dyn ToSql + Sync>, Error> {
    match param {
        PgParam::Null(hint) => Ok(bind_null(target.or(hint.as_ref()))),
        PgParam::Int(value) => bind_int(*value, target),
        PgParam::Bool(value) => Ok(bind_bool(*value, target)),
        PgParam::Float(value) => Ok(Box::new(*value)),
        PgParam::Text(value) => Ok(Box::new(value.clone())),
        PgParam::Blob(value) => Ok(Box::new(value.clone())),
    }
}

fn bind_null(target: Option<&PgType>) -> Box<dyn ToSql + Sync> {
    match target {
        Some(&PgType::INT8) => Box::new(None::<i64>),
        Some(&PgType::INT4) => Box::new(None::<i32>),
        Some(&PgType::INT2) => Box::new(None::<i16>),
        Some(&PgType::FLOAT8) => Box::new(None::<f64>),
        Some(&PgType::BOOL) => Box::new(None::<bool>),
        Some(&PgType::BYTEA) => Box::new(None::<Vec<u8>>),
        _ => Box::new(None::<String>),
    }
}

fn bind_int(value: i64, target: Option<&PgType>) -> Result<Box<dyn ToSql + Sync>, Error> {
    match target {
        Some(&PgType::INT4) => {
            let narrow = i32::try_from(value)
                .map_err(|error| Error::ToSqlConversionFailure(Box::new(error)))?;
            Ok(Box::new(narrow))
        }
        Some(&PgType::INT2) => {
            let narrow = i16::try_from(value)
                .map_err(|error| Error::ToSqlConversionFailure(Box::new(error)))?;
            Ok(Box::new(narrow))
        }
        Some(&PgType::BOOL) => Ok(Box::new(value != 0)),
        Some(&PgType::FLOAT8) =>
        {
            #[allow(clippy::cast_precision_loss)]
            Ok(Box::new(value as f64))
        }
        _ => Ok(Box::new(value)),
    }
}

fn bind_bool(value: bool, target: Option<&PgType>) -> Box<dyn ToSql + Sync> {
    match target {
        Some(&PgType::BOOL) => Box::new(value),
        Some(&PgType::INT4) => Box::new(i32::from(value)),
        Some(&PgType::INT2) => Box::new(i16::from(value)),
        _ => Box::new(i64::from(value)),
    }
}

fn extract_pg_cell(row: &postgres::Row, index: usize, pg_type: &PgType) -> Result<PgCell, Error> {
    match *pg_type {
        PgType::INT8 => row
            .try_get::<_, Option<i64>>(index)
            .map(|opt| opt.map_or(PgCell::Null, PgCell::Int)),
        PgType::INT4 => row
            .try_get::<_, Option<i32>>(index)
            .map(|opt| opt.map_or(PgCell::Null, |v| PgCell::Int(i64::from(v)))),
        PgType::INT2 => row
            .try_get::<_, Option<i16>>(index)
            .map(|opt| opt.map_or(PgCell::Null, |v| PgCell::Int(i64::from(v)))),
        PgType::BOOL => row
            .try_get::<_, Option<bool>>(index)
            .map(|opt| opt.map_or(PgCell::Null, PgCell::Bool)),
        PgType::FLOAT8 => row
            .try_get::<_, Option<f64>>(index)
            .map(|opt| opt.map_or(PgCell::Null, PgCell::Float)),
        PgType::FLOAT4 => row
            .try_get::<_, Option<f32>>(index)
            .map(|opt| opt.map_or(PgCell::Null, |v| PgCell::Float(f64::from(v)))),
        PgType::BYTEA => row
            .try_get::<_, Option<Vec<u8>>>(index)
            .map(|opt| opt.map_or(PgCell::Null, PgCell::Blob)),
        PgType::NUMERIC => row
            .try_get::<_, Option<PgNumericInt>>(index)
            .map(|opt| opt.map_or(PgCell::Null, |v| PgCell::Int(v.0))),
        PgType::TEXT | PgType::VARCHAR | PgType::NAME | PgType::BPCHAR | PgType::UNKNOWN => row
            .try_get::<_, Option<String>>(index)
            .map(|opt| opt.map_or(PgCell::Null, PgCell::Text)),
        _ => row
            .try_get::<_, Option<String>>(index)
            .map(|opt| opt.map_or(PgCell::Null, PgCell::Text)),
    }
    .map_err(|error| Error::from_pg("decode row column", &error))
}

/// Exact integer decoder for PostgreSQL `NUMERIC` (returned by `SUM(BIGINT)`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PgNumericInt(i64);

impl<'a> FromSql<'a> for PgNumericInt {
    fn from_sql(_ty: &PgType, raw: &'a [u8]) -> Result<Self, Box<dyn StdError + Sync + Send>> {
        decode_pg_numeric_i64(raw).map(Self)
    }

    accepts!(NUMERIC);
}

fn decode_pg_numeric_i64(raw: &[u8]) -> Result<i64, Box<dyn StdError + Sync + Send>> {
    if raw.len() < 8 {
        return Err(Box::new(SimpleDecodeError("truncated PostgreSQL NUMERIC")));
    }
    let ndigits = usize::from(u16::from_be_bytes([raw[0], raw[1]]));
    let weight = i16::from_be_bytes([raw[2], raw[3]]);
    let sign = u16::from_be_bytes([raw[4], raw[5]]);
    let expected_len = 8 + ndigits * 2;
    if raw.len() != expected_len {
        return Err(Box::new(SimpleDecodeError(
            "invalid PostgreSQL NUMERIC length",
        )));
    }
    if sign != 0x0000 && sign != 0x4000 {
        return Err(Box::new(SimpleDecodeError("non-finite PostgreSQL NUMERIC")));
    }
    if ndigits == 0 {
        return Ok(0);
    }
    let mut magnitude: i128 = 0;
    for idx in 0..ndigits {
        let offset = 8 + idx * 2;
        let digit = i128::from(u16::from_be_bytes([raw[offset], raw[offset + 1]]));
        let idx_i32 = i32::try_from(idx)
            .map_err(|_| Box::new(SimpleDecodeError("NUMERIC digit index overflow")))?;
        let power = i32::from(weight) - idx_i32;
        if power < 0 {
            if digit != 0 {
                return Err(Box::new(SimpleDecodeError(
                    "non-integer PostgreSQL NUMERIC",
                )));
            }
            continue;
        }
        let scale = 10_000_i128
            .checked_pow(
                u32::try_from(power)
                    .map_err(|_| Box::new(SimpleDecodeError("NUMERIC exponent overflow")))?,
            )
            .ok_or_else(|| Box::new(SimpleDecodeError("NUMERIC magnitude overflow")))?;
        let term = digit
            .checked_mul(scale)
            .ok_or_else(|| Box::new(SimpleDecodeError("NUMERIC product overflow")))?;
        magnitude = magnitude
            .checked_add(term)
            .ok_or_else(|| Box::new(SimpleDecodeError("NUMERIC sum overflow")))?;
    }
    let signed = if sign == 0x4000 {
        magnitude
            .checked_neg()
            .ok_or_else(|| Box::new(SimpleDecodeError("NUMERIC negation overflow")))?
    } else {
        magnitude
    };
    i64::try_from(signed).map_err(|error| Box::new(error) as Box<dyn StdError + Sync + Send>)
}

fn decode_mismatch(index: usize, expected: Type, actual: &PgCell) -> Error {
    let actual_ty = match actual {
        PgCell::Null => Type::Null,
        PgCell::Int(_) | PgCell::Bool(_) => Type::Integer,
        PgCell::Float(_) => Type::Real,
        PgCell::Text(_) => Type::Text,
        PgCell::Blob(_) => Type::Blob,
    };
    Error::FromSqlConversionFailure(
        index,
        actual_ty,
        Box::new(SimpleDecodeError(match expected {
            Type::Null => "expected NULL",
            Type::Integer => "expected INTEGER",
            Type::Real => "expected REAL",
            Type::Text => "expected TEXT",
            Type::Blob => "expected BLOB",
        })),
    )
}

#[derive(Debug)]
struct SimpleDecodeError(&'static str);

impl fmt::Display for SimpleDecodeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.0)
    }
}

impl StdError for SimpleDecodeError {}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode_numeric(weight: i16, sign: u16, digits: &[u16]) -> Vec<u8> {
        let mut out = Vec::with_capacity(8 + digits.len() * 2);
        let ndigits = u16::try_from(digits.len()).unwrap_or(0);
        out.extend_from_slice(&ndigits.to_be_bytes());
        out.extend_from_slice(&weight.to_be_bytes());
        out.extend_from_slice(&sign.to_be_bytes());
        out.extend_from_slice(&0_u16.to_be_bytes());
        for digit in digits {
            out.extend_from_slice(&digit.to_be_bytes());
        }
        out
    }

    #[test]
    fn numeric_i64_decoder_handles_zero_positive_negative_and_rejects_fractions()
    -> Result<(), Box<dyn StdError + Send + Sync>> {
        assert_eq!(decode_pg_numeric_i64(&encode_numeric(0, 0x0000, &[]))?, 0);
        assert_eq!(
            decode_pg_numeric_i64(&encode_numeric(0, 0x0000, &[42]))?,
            42
        );
        assert_eq!(
            decode_pg_numeric_i64(&encode_numeric(1, 0x0000, &[1, 2345]))?,
            12_345
        );
        assert_eq!(
            decode_pg_numeric_i64(&encode_numeric(1, 0x4000, &[9, 9999]))?,
            -99_999
        );
        assert!(decode_pg_numeric_i64(&encode_numeric(-1, 0x0000, &[5000])).is_err());
        Ok(())
    }
}
