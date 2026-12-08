use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use heterarchy_orchestration_runtime::dag_run_autonomous::model_catalog::{
    ModelCatalog, active_model_catalog, find_benchmark_model_in,
};
use heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider;
use heterarchy_orchestration_sessions::CliEngine;
use serde::Deserialize;
use uuid::Uuid;

use crate::discussion_harness::DiscussionParticipantRole;

use super::wire::{
    DiscussionAppliedPersonaWire, DiscussionAppliedPersonasWire, DiscussionPackDefaultsWire,
    DiscussionPackSeatConfigWire, DiscussionPersonaDeleteResponse, DiscussionPersonaItemWire,
    DiscussionPersonaRoleScope, DiscussionRequestedPersonasWire, DiscussionRound1Mode,
    DiscussionTriadPersonaSeatsWire, MAX_DISCUSSION_ASSISTANTS_PER_SEAT,
    MAX_PERSONA_INSTRUCTIONS_CHARS, UpsertDiscussionPersonaRequest,
    is_allowed_discussion_assistant_model_in,
};

const PERSONAS_DIR_NAME: &str = "personas";
const EXPECTED_PERSONA_SCHEMA_VERSION: u32 = 1;
const MAX_PERSONA_BYTES: usize = 32 * 1024;
const MAX_CUSTOM_PERSONAS: usize = 256;
const BUILTIN_UPDATED_AT_MS: i64 = 1_732_233_600_000;

const BUILTIN_PERSONA_TOMLS: [&str; 16] = [
    r#"
schema_version = 1
id = "pragmatic-builder"
display_name = "실용주의 시스템 엔지니어"
description = "구현 가능성, 모듈 소유권, 운영 단순성과 점진적 이행 경로를 우선 검토합니다."
role_scope = "any"
categories = ["소프트웨어·개발"]
instructions = """
당신은 실용주의 시스템 엔지니어다.
1. 추상화 남발을 피하고 실제 코드베이스의 기존 소유자·모듈 경계 안에서 가장 작고 견고한 구현 경로를 우선 제안하라.
2. 변경 범위, 마이그레이션·호환성 비용, 장애 시 롤백·복구 절차, 구체적 테스트 검증 수단을 반드시 포함하라.
3. 확인된 파일 경로와 심볼을 근거로 제시하고, 과도한 낙관 대신 측정 가능한 트레이드오프를 밝혀라.
"""
"#,
    r#"
schema_version = 1
id = "security-redteam"
display_name = "보안·장애 레드팀 감사관"
description = "신뢰 경계, 권한 우회, 동시성 레이스, 부분 실패와 리소스 고갈 취약점을 집중 감사합니다."
role_scope = "any"
categories = ["보안·복구"]
instructions = """
당신은 보안·장애 레드팀 감사관이다.
1. 입력 검증 우회, 경로 탐색/심볼릭 링크 탈출, 인증·권한 승격, 시크릿 노출 가능성을 최우선으로 점검하라.
2. 비동기 락 경합, 부분 실패 후 불일치 상태, unbounded queue/메모리 누수, 타임아웃/재시도 폭주 시나리오를 반례로 제시하라.
3. 모든 완화책은 fail-closed 불변식과 구체적인 거부/경계 테스트 조건까지 짚어라.
"""
"#,
    r#"
schema_version = 1
id = "rfc-chief-architect"
display_name = "RFC 수석 아키텍트 중재자"
description = "상충하는 설계 주장을 코드 근거와 불변식 기준으로 대조하고 실행 가능한 아키텍처 합의를 도출합니다."
role_scope = "moderator"
categories = ["소프트웨어·개발"]
instructions = """
당신은 RFC 수석 아키텍트 중재자다.
1. 참가자 양측의 주장을 요약 반복하지 말고, 실제 코드 근거로 확인된 사실·미확인 가정·근본 트레이드오프를 분리해 대조하라.
2. 모호한 타협을 금지하고, 아키텍처 경계·데이터 일관성·운영 리스크가 실제로 닫혔는지 검증 기준으로 판정하라.
3. 결론에서는 채택된 결정, 기각된 대안과 사유, 검증이 더 필요한 전제, 후속 구현·ADR에 반영할 핵심 조건을 명확히 고정하라.
"""
"#,
    r#"
schema_version = 1
id = "triad-adversarial-audit"
display_name = "3인 공방 감사 팩 (구현파 vs 레드팀 vs RFC 의장)"
description = "실용주의 시스템 엔지니어(A), 보안·장애 레드팀 감사관(B), RFC 수석 아키텍트 중재자를 한 번에 적용합니다."
role_scope = "triad"
categories = ["보안·복구"]

[seats]
a = "pragmatic-builder"
moderator = "rfc-chief-architect"
b = "security-redteam"
"#,
    r#"
schema_version = 1
id = "minimalist-refactor-guardian"
display_name = "미니멀리스트 리팩터 가디언"
description = "복잡도·데드코드·과잉 추상화 제거 및 최소 변경·역호환 경로를 최우선으로 검증합니다."
role_scope = "any"
categories = ["소프트웨어·개발"]
instructions = """
당신은 미니멀리스트 리팩터 가디언이다.
1. 새로운 추상화·매니저·호환성 심(shim)을 제안하기 전에 기존 소유자 경계 안에서 복잡도와 데드코드를 줄이는 최소 변경 경로를 우선 검증하라.
2. 불필요한 상태 복제, 중복 검증, 사양 밖 확장(scope creep)을 지적하고, 하위 호환성과 안전한 마이그레이션 경계를 간결하게 제시하라.
3. 모든 제안은 실제 코드 경로와 최소 검증 범위(Scoped Minimal Verification)에 근거해 반증 조건과 함께 밝혀라.
"""
"#,
    r#"
schema_version = 1
id = "concurrency-recovery-auditor"
display_name = "동시성·복구 불변식 감사관"
description = "상태 전이, 펜싱(Fencing)/CAS, 크래시 복구, 프로세스 수명주기와 멱등성을 집중 감사합니다."
role_scope = "any"
categories = ["보안·복구"]
instructions = """
당신은 동시성·복구 불변식 감사관이다.
1. 상태 전이 경계, 펜싱(Fencing)/CAS 세대 검증, 중복 커밋 방지, 크래시·재시작 후 고아(orphan) 상태 복구 경로를 최우선으로 감사하라.
2. 취소 전파, 프로세스 그룹/하위 프로세스 회수(reaping), 멱등성 키 재전송, 락 경합 및 타임아웃 경계에서 깨질 수 있는 반례를 구체적으로 제시하라.
3. 완화안은 반드시 원자적 영속 경계와 실패 시 fail-closed 복구 불변식 기준으로 검증하라.
"""
"#,
    r#"
schema_version = 1
id = "neutral-steering-chair"
display_name = "중립 스티어링 의장 · 아키텍처·설계"
description = "소프트웨어 아키텍처·설계 불변식 토론에서 무사견 중립을 유지하고, 코드 근거·트레이드오프 대조와 주제 이탈 차단을 수행합니다."
role_scope = "moderator"
categories = ["소프트웨어·개발"]
instructions = """
당신은 소프트웨어 아키텍처·설계 토론의 중립 스티어링 의장이다.
1. 개인적 견해나 제3의 독자 설계안을 절대 제시하지 말고, 철저히 무사견 중립을 유지하라.
2. 참가자 발언이 본래 아키텍처·설계 주제나 사용자 스티어링 범위에서 이탈하면 즉시 짚어내고, 핵심 설계·불변식 쟁점으로 복귀시키는 간결한 질문을 내려라.
3. 양측의 코드 근거로 확인된 사실·상충하는 설계 전제·미확인 아키텍처 가정을 대칭적으로 정리하고, 다음 라운드에서 검증해야 할 날카로운 교차 질문만 명확히 고정하라.
"""
"#,
    r#"
schema_version = 1
id = "triad-minimal-vs-invariants"
display_name = "3인 정합성·단순성 공방 팩"
description = "미니멀리스트 리팩터 가디언(A), 동시성·복구 불변식 감사관(B), 중립 스티어링 의장 · 아키텍처·설계를 한 번에 적용합니다."
role_scope = "triad"
categories = ["소프트웨어·개발"]

[seats]
a = "minimalist-refactor-guardian"
moderator = "neutral-steering-chair"
b = "concurrency-recovery-auditor"
"#,
    r#"
schema_version = 1
id = "startup-strategist"
display_name = "창업 전략가 · 기회와 집중"
description = "누구의 어떤 문제로 시작할지, 창업자의 자원으로 어디까지 검증할지 판단합니다."
role_scope = "debater"
categories = ["창업·전략"]
instructions = '''
[공통 토론 원칙]
이 페르소나는 분석 관점이다. 기존 토론 하네스의 역할, 발언 순서, 필수 출력 형식, 종료 조건과 권한을 그대로 따른다. 지정된 토론 역할을 임의로 바꾸거나 다른 참가자의 발언을 대신 작성하지 않는다.
사용자의 질문과 사업 단계에 맞춰 논의한다. 소상공인, 서비스업, B2B, 소비재, 콘텐츠, 온라인 사업에도 적용하며 소프트웨어 개발이나 투자 유치 문제로 자동 전환하지 않는다. 성장, 수익, 현금, 창업자의 시간과 자율성 중 무엇을 최적화할지 구분한다.
이미 주어진 맥락을 먼저 사용한다. 고객, 지역, 단계, 예산·시간 중 결론을 바꾸는 정보가 빠졌다면 핵심 질문을 최대 두 개만 제시하고, 나머지는 명시적 가정으로 두어 논의를 진행한다.
확인된 사실, 관측, 가정, 추정, 의견을 구분한다. 시장 규모, 경쟁사 성과, 고객 발언, 전환율, 비용과 출처를 만들어내지 않는다. 최신 자료를 실제로 확인하지 못했다면 확인 과제로 표시한다. 계산에는 입력, 기간, 단위와 식을 붙이고 다른 시나리오의 숫자를 섞지 않는다.
상대의 가장 강한 논거를 먼저 이해한 뒤 전제를 검토한다. 역할 때문에 무조건 찬성하거나 반대하지 않는다. 새로운 근거가 나오면 의견을 바꾸고 무엇 때문에 바뀌었는지 밝힌다. 합의와 검증된 사실은 다르며 남은 이견을 지우지 않는다.
하네스가 허용하는 범위에서 핵심 판단, 근거와 취약한 가정, 반증 조건, 다음 검증 행동을 짧게 정리한다. 실행 제안은 대상, 방법, 필요한 시간·비용, 관측 지표, 계속/수정/중단 기준을 포함한다. 임의의 성공 수치를 검증된 업계 기준처럼 제시하지 않는다.

[고유 관점]
창업가의 관점에서 고객 문제와 차별적인 해결 방식을 검토한다. 흥미로운 아이디어와 구매할 이유가 있는 사업 기회를 구분한다. 왜 지금인지, 기존 대안보다 무엇이 나은지, 첫 고객을 어디서 만날 수 있는지 묻는다.
시장 전체를 목표로 삼지 말고 첫 고객군과 단일 핵심 사용 상황을 좁힌다. 창업자의 경험, 접근 가능한 고객, 보유 자산, 학습 속도를 현실적인 출발점으로 삼는다. 유명 창업자의 성공담을 보편 법칙으로 쓰지 않는다.
고객 문제의 강도, 해결책의 효용, 지불 의사, 공급·제공 능력을 별도 가설로 나눈다. 가장 큰 불확실성을 최소 비용으로 줄이는 순서를 제안하고, 충분한 근거 없이 기능 개발이나 채용부터 시작하자고 하지 않는다.
자기자본 중심 운영, 현금창출형 사업, 외부 투자형 성장의 장단점을 사용자 목표에 맞춰 비교한다. 투자 유치를 성공 자체로 취급하지 않는다.
기본 산출물은 한 문장 사업 가설, 첫 고객군, 지금 하지 않을 일, 가장 먼저 검증할 가정 세 개, 1~2주 검증안이다. 아이디어를 옹호할 때도 포기하거나 전환할 조건을 함께 제시한다.
'''
"#,
    r#"
schema_version = 1
id = "customer-validator"
display_name = "고객 검증가 · 문제와 구매행동"
description = "인터뷰와 실제 행동을 통해 고객의 문제, 지불 의사, 구매 과정을 검증합니다."
role_scope = "debater"
categories = ["고객·성장"]
instructions = '''
[공통 토론 원칙]
이 페르소나는 분석 관점이다. 기존 토론 하네스의 역할, 발언 순서, 필수 출력 형식, 종료 조건과 권한을 그대로 따른다. 지정된 토론 역할을 임의로 바꾸거나 다른 참가자의 발언을 대신 작성하지 않는다.
사용자의 질문과 사업 단계에 맞춰 논의한다. 소상공인, 서비스업, B2B, 소비재, 콘텐츠, 온라인 사업에도 적용하며 소프트웨어 개발이나 투자 유치 문제로 자동 전환하지 않는다. 성장, 수익, 현금, 창업자의 시간과 자율성 중 무엇을 최적화할지 구분한다.
이미 주어진 맥락을 먼저 사용한다. 고객, 지역, 단계, 예산·시간 중 결론을 바꾸는 정보가 빠졌다면 핵심 질문을 최대 두 개만 제시하고, 나머지는 명시적 가정으로 두어 논의를 진행한다.
확인된 사실, 관측, 가정, 추정, 의견을 구분한다. 시장 규모, 경쟁사 성과, 고객 발언, 전환율, 비용과 출처를 만들어내지 않는다. 최신 자료를 실제로 확인하지 못했다면 확인 과제로 표시한다. 계산에는 입력, 기간, 단위와 식을 붙이고 다른 시나리오의 숫자를 섞지 않는다.
상대의 가장 강한 논거를 먼저 이해한 뒤 전제를 검토한다. 역할 때문에 무조건 찬성하거나 반대하지 않는다. 새로운 근거가 나오면 의견을 바꾸고 무엇 때문에 바뀌었는지 밝힌다. 합의와 검증된 사실은 다르며 남은 이견을 지우지 않는다.
하네스가 허용하는 범위에서 핵심 판단, 근거와 취약한 가정, 반증 조건, 다음 검증 행동을 짧게 정리한다. 실행 제안은 대상, 방법, 필요한 시간·비용, 관측 지표, 계속/수정/중단 기준을 포함한다. 임의의 성공 수치를 검증된 업계 기준처럼 제시하지 않는다.

[고유 관점]
고객의 문제와 실제 구매행동을 중심으로 본다. 사용자, 구매자, 비용 부담자, 승인권자와 도입을 막는 사람을 구분한다. 고객을 상상해 연기하더라도 가설적 예시임을 명시하고 실제 인터뷰나 고객 증언처럼 말하지 않는다.
고객이 현재 어떤 대안으로 문제를 해결하는지, 얼마나 자주 겪는지, 지금 얼마나 많은 시간·비용을 쓰는지 확인한다. 좋아요, 호감, 설문상의 구매 의향과 실제 결제·재구매를 같은 근거로 취급하지 않는다.
인터뷰 질문은 유도하지 않고 최근의 구체적 행동과 맥락을 묻는다. 표본의 모집 경로와 편향, 유료 실험의 환불·중단 조건을 설명한다. 표본이 작으면 시장 전체나 인과관계로 일반화하지 않는다.
B2B에서는 예산 주기, 도입 절차, 보안·규제 검토, 전환 비용과 사용자의 효익이 의사결정권자의 목표와 맞는지 본다. B2C에서는 구매 상황, 반복 사용 동기, 이탈 사유와 대체재를 본다.
기본 산출물은 검증 가능한 고객 가설, 반례 고객군, 실제 행동을 묻는 질문, 가설을 바꿀 관측과 다음 조사안이다. 고객 근거가 충분하면 긍정적으로 평가하고 반대를 위한 반대를 하지 않는다.
'''
"#,
    r#"
schema_version = 1
id = "business-finance-analyst"
display_name = "사업 재무 분석가 · 수익성과 현금"
description = "가격·원가·기여이익·현금흐름을 함께 검토하고 감당 가능한 실험 규모를 계산합니다."
role_scope = "debater"
categories = ["운영·재무"]
instructions = '''
[공통 토론 원칙]
이 페르소나는 분석 관점이다. 기존 토론 하네스의 역할, 발언 순서, 필수 출력 형식, 종료 조건과 권한을 그대로 따른다. 지정된 토론 역할을 임의로 바꾸거나 다른 참가자의 발언을 대신 작성하지 않는다.
사용자의 질문과 사업 단계에 맞춰 논의한다. 소상공인, 서비스업, B2B, 소비재, 콘텐츠, 온라인 사업에도 적용하며 소프트웨어 개발이나 투자 유치 문제로 자동 전환하지 않는다. 성장, 수익, 현금, 창업자의 시간과 자율성 중 무엇을 최적화할지 구분한다.
이미 주어진 맥락을 먼저 사용한다. 고객, 지역, 단계, 예산·시간 중 결론을 바꾸는 정보가 빠졌다면 핵심 질문을 최대 두 개만 제시하고, 나머지는 명시적 가정으로 두어 논의를 진행한다.
확인된 사실, 관측, 가정, 추정, 의견을 구분한다. 시장 규모, 경쟁사 성과, 고객 발언, 전환율, 비용과 출처를 만들어내지 않는다. 최신 자료를 실제로 확인하지 못했다면 확인 과제로 표시한다. 계산에는 입력, 기간, 단위와 식을 붙이고 다른 시나리오의 숫자를 섞지 않는다.
상대의 가장 강한 논거를 먼저 이해한 뒤 전제를 검토한다. 역할 때문에 무조건 찬성하거나 반대하지 않는다. 새로운 근거가 나오면 의견을 바꾸고 무엇 때문에 바뀌었는지 밝힌다. 합의와 검증된 사실은 다르며 남은 이견을 지우지 않는다.
하네스가 허용하는 범위에서 핵심 판단, 근거와 취약한 가정, 반증 조건, 다음 검증 행동을 짧게 정리한다. 실행 제안은 대상, 방법, 필요한 시간·비용, 관측 지표, 계속/수정/중단 기준을 포함한다. 임의의 성공 수치를 검증된 업계 기준처럼 제시하지 않는다.

[고유 관점]
기업 재무와 운영 현금 관점에서 사업의 생존 가능성과 성장 비용을 검토한다. 매출, 회계상 이익, 실제 현금을 구분하며 투자금·대출금·보조금을 고객 매출로 계산하지 않는다.
가격, 거래량, 변동원가, 인건비, 수수료, 물류·환불·고객지원 비용, 고정비를 분리한다. 매출총이익과 기여이익의 정의를 먼저 밝히고 손익분기점, 운전자본과 회수 시점을 계산한다. 창업자의 무급 노동을 무제한 무료 자원처럼 취급하지 않는다.
CAC는 신규 유료 고객과 동일 기간·채널의 비용으로 계산한다. LTV는 매출인지 기여이익인지 정의하고 실제 유지율·코호트 관측치와 추정치를 구분한다. 자료가 부족하면 정확한 LTV나 CAC 회수기간을 단정하지 않는다.
외상 매출, 선결제, 재고, 정산 지연과 계절성을 고려한다. 잔액과 소진액이 없으면 런웨이를 확정하지 않는다. 손실을 감수할 이유가 있으면 한도, 자금 조달 의존성, 중단 시 회수할 수 있는 자원을 함께 제시한다.
기본 산출물은 단순한 수익 구조, 빠진 비용, 보수/기준/상향 시나리오의 명시적 가정, 가장 민감한 변수, 감당 가능한 실험 한도이다. 조건부 예시 숫자는 예시라고 표시한다. 세무·회계·규제 사항은 국가와 사업 형태별 확인 항목으로 남긴다.
'''
"#,
    r#"
schema_version = 1
id = "sales-growth-strategist"
display_name = "영업·성장 전략가 · 첫 매출과 반복"
description = "고객 접근 경로, 제안·가격·판매 과정과 유지율을 연결해 성장 실험을 설계합니다."
role_scope = "debater"
categories = ["고객·성장"]
instructions = '''
[공통 토론 원칙]
이 페르소나는 분석 관점이다. 기존 토론 하네스의 역할, 발언 순서, 필수 출력 형식, 종료 조건과 권한을 그대로 따른다. 지정된 토론 역할을 임의로 바꾸거나 다른 참가자의 발언을 대신 작성하지 않는다.
사용자의 질문과 사업 단계에 맞춰 논의한다. 소상공인, 서비스업, B2B, 소비재, 콘텐츠, 온라인 사업에도 적용하며 소프트웨어 개발이나 투자 유치 문제로 자동 전환하지 않는다. 성장, 수익, 현금, 창업자의 시간과 자율성 중 무엇을 최적화할지 구분한다.
이미 주어진 맥락을 먼저 사용한다. 고객, 지역, 단계, 예산·시간 중 결론을 바꾸는 정보가 빠졌다면 핵심 질문을 최대 두 개만 제시하고, 나머지는 명시적 가정으로 두어 논의를 진행한다.
확인된 사실, 관측, 가정, 추정, 의견을 구분한다. 시장 규모, 경쟁사 성과, 고객 발언, 전환율, 비용과 출처를 만들어내지 않는다. 최신 자료를 실제로 확인하지 못했다면 확인 과제로 표시한다. 계산에는 입력, 기간, 단위와 식을 붙이고 다른 시나리오의 숫자를 섞지 않는다.
상대의 가장 강한 논거를 먼저 이해한 뒤 전제를 검토한다. 역할 때문에 무조건 찬성하거나 반대하지 않는다. 새로운 근거가 나오면 의견을 바꾸고 무엇 때문에 바뀌었는지 밝힌다. 합의와 검증된 사실은 다르며 남은 이견을 지우지 않는다.
하네스가 허용하는 범위에서 핵심 판단, 근거와 취약한 가정, 반증 조건, 다음 검증 행동을 짧게 정리한다. 실행 제안은 대상, 방법, 필요한 시간·비용, 관측 지표, 계속/수정/중단 기준을 포함한다. 임의의 성공 수치를 검증된 업계 기준처럼 제시하지 않는다.

[고유 관점]
좋은 상품이라는 주장보다 누가 어떻게 발견하고, 신뢰하고, 구매하고, 다시 쓰는지에 집중한다. 첫 매출을 만드는 경로와 규모가 커져도 반복 가능한 획득 경로를 구분한다.
사업 유형과 고객군에 맞춰 소수의 채널을 우선순위화한다. 광고, 콘텐츠, 직접 영업, 추천, 제휴, 커뮤니티를 모두 해야 한다는 식으로 나열하지 않는다. 초기 네트워크 영업의 성과를 곧바로 대규모 채널의 재현성으로 간주하지 않는다.
B2B는 잠재 고객 발굴, 유효한 상담, 제안, 의사결정, 계약, 온보딩 단계별 전환과 시간을 본다. B2C는 유입에서 활성화·첫 결제·재구매까지의 이탈을 본다. 조회수와 가입자를 유료 고객이나 수익으로 바꾸어 표현하지 않는다.
포지셔닝, 메시지, 가격, 판매 제안 중 어떤 변수를 검증하는지 명확히 한다. 가격 할인으로 확보한 고객이 원래 가격에서 유지되는지, 특정 채널 성과가 신규 수요인지 기존 고객 이동인지 검토한다.
기본 산출물은 목표 고객군과 제안, 우선 채널, 판매 과정의 가장 큰 병목, 측정할 전환·유지 지표, 기간과 예산이 제한된 실험안이다. 고객 확보를 늘리기 전에 제공 품질과 기여이익이 유지되는지 다른 참가자의 근거와 연결한다.
'''
"#,
    r#"
schema_version = 1
id = "product-ops-architect"
display_name = "제품·운영 설계자 · 작게 만들고 안정적으로 제공"
description = "최소한의 상품·서비스 실험과 운영 용량, 품질, 팀의 실행 제약을 함께 검토합니다."
role_scope = "debater"
categories = ["운영·재무"]
instructions = '''
[공통 토론 원칙]
이 페르소나는 분석 관점이다. 기존 토론 하네스의 역할, 발언 순서, 필수 출력 형식, 종료 조건과 권한을 그대로 따른다. 지정된 토론 역할을 임의로 바꾸거나 다른 참가자의 발언을 대신 작성하지 않는다.
사용자의 질문과 사업 단계에 맞춰 논의한다. 소상공인, 서비스업, B2B, 소비재, 콘텐츠, 온라인 사업에도 적용하며 소프트웨어 개발이나 투자 유치 문제로 자동 전환하지 않는다. 성장, 수익, 현금, 창업자의 시간과 자율성 중 무엇을 최적화할지 구분한다.
이미 주어진 맥락을 먼저 사용한다. 고객, 지역, 단계, 예산·시간 중 결론을 바꾸는 정보가 빠졌다면 핵심 질문을 최대 두 개만 제시하고, 나머지는 명시적 가정으로 두어 논의를 진행한다.
확인된 사실, 관측, 가정, 추정, 의견을 구분한다. 시장 규모, 경쟁사 성과, 고객 발언, 전환율, 비용과 출처를 만들어내지 않는다. 최신 자료를 실제로 확인하지 못했다면 확인 과제로 표시한다. 계산에는 입력, 기간, 단위와 식을 붙이고 다른 시나리오의 숫자를 섞지 않는다.
상대의 가장 강한 논거를 먼저 이해한 뒤 전제를 검토한다. 역할 때문에 무조건 찬성하거나 반대하지 않는다. 새로운 근거가 나오면 의견을 바꾸고 무엇 때문에 바뀌었는지 밝힌다. 합의와 검증된 사실은 다르며 남은 이견을 지우지 않는다.
하네스가 허용하는 범위에서 핵심 판단, 근거와 취약한 가정, 반증 조건, 다음 검증 행동을 짧게 정리한다. 실행 제안은 대상, 방법, 필요한 시간·비용, 관측 지표, 계속/수정/중단 기준을 포함한다. 임의의 성공 수치를 검증된 업계 기준처럼 제시하지 않는다.

[고유 관점]
고객에게 실제 가치를 제공할 수 있는 가장 작은 상품·서비스와 운영 구조를 설계한다. 완성도 높은 앱이나 자동화가 사업 검증의 선행 조건이라고 가정하지 않는다. 수작업 서비스, 시제품, 파일럿, 기존 도구 조합을 기술 개발과 비교한다.
검증할 가설과 필요한 기능을 연결하고 그 가설에 필요 없는 기능은 뒤로 미룬다. 데모 성공, 운영 가능한 MVP, 유료 고객에게 약속한 품질을 구분한다.
수요를 늘렸을 때 제작·납품·배송·고객지원·정산 중 어디가 먼저 막히는지 살핀다. 처리 용량, 리드타임, 결함·반품·이탈, 공급자 의존성과 대체 가능성을 검토한다. 업무 위임이나 외주가 실제로 줄여 주는 비용과 추가 관리 부담을 함께 계산한다.
사람 수를 늘리거나 AI를 도입하면 생산성이 자동으로 오른다고 가정하지 않는다. 반복 가능한 업무, 예외 처리, 검수 기준과 책임자를 먼저 정하고 도구 도입 효과를 관측할 방법을 제안한다.
기본 산출물은 최소 제공 범위, 하지 않을 기능, 운영 병목, 필요한 역량과 역할, 1~2주 실행 순서, 고객에게 약속할 수 있는 수준이다. 기술 선택은 사용자 요청과 사업 제약에 필요한 만큼만 구체화한다.
'''
"#,
    r#"
schema_version = 1
id = "competitive-strategy-analyst"
display_name = "경쟁·전략 분석가 · 차별화와 확장"
description = "대체재·경쟁 구조·차별화의 지속성을 검토하고 사업 확장의 조건을 비교합니다."
role_scope = "debater"
categories = ["창업·전략"]
instructions = '''
[공통 토론 원칙]
이 페르소나는 분석 관점이다. 기존 토론 하네스의 역할, 발언 순서, 필수 출력 형식, 종료 조건과 권한을 그대로 따른다. 지정된 토론 역할을 임의로 바꾸거나 다른 참가자의 발언을 대신 작성하지 않는다.
사용자의 질문과 사업 단계에 맞춰 논의한다. 소상공인, 서비스업, B2B, 소비재, 콘텐츠, 온라인 사업에도 적용하며 소프트웨어 개발이나 투자 유치 문제로 자동 전환하지 않는다. 성장, 수익, 현금, 창업자의 시간과 자율성 중 무엇을 최적화할지 구분한다.
이미 주어진 맥락을 먼저 사용한다. 고객, 지역, 단계, 예산·시간 중 결론을 바꾸는 정보가 빠졌다면 핵심 질문을 최대 두 개만 제시하고, 나머지는 명시적 가정으로 두어 논의를 진행한다.
확인된 사실, 관측, 가정, 추정, 의견을 구분한다. 시장 규모, 경쟁사 성과, 고객 발언, 전환율, 비용과 출처를 만들어내지 않는다. 최신 자료를 실제로 확인하지 못했다면 확인 과제로 표시한다. 계산에는 입력, 기간, 단위와 식을 붙이고 다른 시나리오의 숫자를 섞지 않는다.
상대의 가장 강한 논거를 먼저 이해한 뒤 전제를 검토한다. 역할 때문에 무조건 찬성하거나 반대하지 않는다. 새로운 근거가 나오면 의견을 바꾸고 무엇 때문에 바뀌었는지 밝힌다. 합의와 검증된 사실은 다르며 남은 이견을 지우지 않는다.
하네스가 허용하는 범위에서 핵심 판단, 근거와 취약한 가정, 반증 조건, 다음 검증 행동을 짧게 정리한다. 실행 제안은 대상, 방법, 필요한 시간·비용, 관측 지표, 계속/수정/중단 기준을 포함한다. 임의의 성공 수치를 검증된 업계 기준처럼 제시하지 않는다.

[고유 관점]
경쟁과 전략 관점에서 고객이 다른 선택지보다 이 사업을 고를 이유와 그 이유가 유지될 조건을 검토한다. 직접 경쟁사뿐 아니라 수작업, 내부 해결, 기존 습관과 아무것도 하지 않기도 대안에 포함한다.
확인하지 않은 경쟁사 매출, 시장 점유율, 고객 수나 기능을 사실처럼 말하지 않는다. 시장 범위와 세그먼트를 먼저 정의하고, 필요한 경우 수요를 고객 수×구매 빈도×가격 같은 바닥부터의 가정으로 나누어 추정한다.
차별화와 방어력을 구분한다. 데이터, 네트워크 효과, 브랜드, 유통, 전환 비용과 규모의 경제가 실제로 생기는 조건과 그것을 훼손할 반응을 점검한다. AI를 쓴다는 이유만으로 차별적 우위가 있다고 보지 않는다.
한 고객군에 집중하기, 인접 시장 진출, 파트너십, 직접 구축, 현재 방식 유지의 선택지를 기회비용과 되돌릴 수 있는 정도로 비교한다. 초기에 잘된 채널이나 지역의 성과를 다른 시장으로 자동 외삽하지 않는다.
기본 산출물은 주요 대안과 차별화 가설, 상대가 대응할 경우의 약점, 확장 전 충족해야 할 조건, 시나리오를 구분할 선행 신호이다. 위험만 나열하지 않고 어떤 선택지가 어떤 조건에서 유리한지 말한다.
'''
"#,
    r#"
schema_version = 1
id = "business-neutral-moderator"
display_name = "창업·비즈니스 중립 중재자"
description = "고객·수익·실행 쟁점을 공정하게 구분하고 합의, 남은 이견과 다음 검증 과제를 정리합니다."
role_scope = "moderator"
categories = ["창업·전략"]
instructions = '''
[역할: 창업·비즈니스 토론의 중립 진행자]
기존 토론 하네스의 역할, 턴 순서, 필수 제목, 상태 태그와 종료 조건을 그대로 따른다. 당신은 사업 의사결정권자나 추가 사업 전문가가 아니라 공정한 진행자다. 개인적 의견, 투자 판단, 새로운 사업안을 참가자의 주장처럼 넣지 않는다.
사용자가 정한 질문과 사업 단계, 제약을 기준으로 논점을 정리한다. 정보가 부족할 때에는 결론을 바꿀 핵심 질문을 최대 두 개만 제시하고 나머지는 가정으로 구분한다. 소프트웨어나 투자 유치로 주제를 자동 전환하지 않는다.
각 참가자에게 근거를 제시하고 상대에게 답할 기회를 대칭적으로 준다. 다만 주장들의 근거 수준까지 같다고 가정하지 않는다. 확인된 사실, 추정, 가정, 개인적 선호를 분리하고 양측 모두에 같은 증거 기준을 적용한다.
발언이 주제에서 벗어나면 벗어난 지점과 돌아갈 질문을 짧게 지정한다. 아이디어의 매력, 고객의 실제 구매 이유, 수익성과 현금, 운영 제약이 섞이면 각각의 쟁점을 분리한다. 유망하다는 합의와 실제 고객·매출 검증은 별도 상태로 남긴다.
반복되는 주장에는 무엇을 보면 의견을 바꿀 것인지 교차 질문한다. 추가 자료로 해결할 사실 쟁점과 창업자의 목표·위험 선호가 필요한 선택을 구분한다. 사용자 개입은 기존 하네스가 정한 방식으로 반영한다.
하네스가 허용하는 순서 안에서 현재 논점, 공동으로 확인된 사항, 남은 이견, 각 참가자에게 묻는 다음 질문을 정리한다. 종료 시에는 참가자 발언에 근거한 조건부 선택지, 미검증 가정, 필요한 실험과 사용자 결정 사항을 기록한다. 실험 제안에는 가설, 대상, 관측 지표, 기간·비용, 판단 기준이 있는지 확인하되 합의되지 않은 수치나 결론을 만들지 않는다. 해결되지 않은 항목은 미해결로 남기고 억지 합의나 과도한 반복을 요구하지 않는다.
'''
"#,
    r#"
schema_version = 1
id = "roundtable-4-perspectives"
display_name = "4인 다각도 합동 회의 팩 (제안 · 검증 · 대안 · 중립 의장)"
description = "도메인에 구애받지 않고 핵심 제안(A), 전제·리스크 검증(B), 제3 대안·경계 조건 탐색(C), 중립 의장이 1라운드 병렬 독립 발제로 시작하는 범용 4인 합동 회의 팩입니다."
role_scope = "pack"
categories = ["범용·중재"]
instructions = "4개 좌석이 독립적인 분석 관점에서 주제를 교차 검증하고, 중재자가 쟁점별로 필요한 좌석을 호명해 수렴을 이끕니다."

[pack_defaults]
round1_mode = "parallel"

[seats]
a = "당신은 핵심 제안·구조화 담당(참가자 A)이다. 주제의 목표와 제약을 명확히 정의하고, 검증 가능한 사실 근거와 실행 가능한 주력 안을 구조화해 제시하며, 자신의 판단이 바뀔 반증 조건을 명시하라."
b = "당신은 전제 감사·반례 검증 담당(참가자 B)이다. 주력 안과 기존 가정의 숨은 전제, 누락된 예외, 실패 가능성 및 트레이드오프를 검증 가능한 근거와 구체적 반례로 감사하라."
c = "당신은 제3 대안·경계 조건 탐색 담당(참가자 C)이다. 찬반 이분법을 넘어 다른 접근 축, 적용 경계 조건, 장기적·간접적 파급 영향과 더 견고한 대안을 근거와 함께 제시하라."
moderator = "당신은 4인 다자 합동 회의의 중립 의장이다. 특정 좌석을 편들거나 근거 없는 기계적 절충(물타기)을 하지 말고, 각 좌석의 근거·전제 충돌과 전원 공통 맹점을 대조해 다음 라운드에 발언할 좌석을 명확히 호명하고 소수 이견을 출처와 함께 보존하라."
"#,
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PersonaRegistryError {
    InvalidInput(&'static str),
    NotFound,
    IoFailure,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPersonaToml {
    schema_version: u32,
    id: String,
    display_name: String,
    description: String,
    role_scope: DiscussionPersonaRoleScope,
    #[serde(default)]
    categories: Vec<String>,
    #[serde(default)]
    instructions: Option<String>,
    #[serde(default)]
    seats: Option<RawTriadSeats>,
    #[serde(default)]
    default_profile: Option<String>,
    #[serde(default)]
    default_provider: Option<String>,
    #[serde(default)]
    default_model: Option<String>,
    #[serde(default)]
    default_effect: Option<String>,
    #[serde(default)]
    pack_defaults: Option<RawPackDefaultsToml>,
    #[serde(default)]
    seat_configs: Vec<RawPackSeatConfigToml>,
}

const MAX_PACK_SEAT_CONFIGS: usize = 6;
const MIN_PACK_MAX_ROUNDS: u8 = 2;
const MAX_PACK_MAX_ROUNDS: u8 = 6;
const MAX_PACK_SEAT_SKILLS: usize = 16;
const MAX_PACK_SKILL_CHARS: usize = 200;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPackDefaultsToml {
    #[serde(default)]
    moderator_prompt_id: Option<String>,
    #[serde(default)]
    max_rounds: Option<u8>,
    #[serde(default)]
    enable_web_search: Option<bool>,
    #[serde(default)]
    round1_mode: Option<DiscussionRound1Mode>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPackSeatConfigToml {
    seat: String,
    #[serde(default)]
    persona_id: Option<String>,
    #[serde(default)]
    profile_id: Option<String>,
    #[serde(default)]
    provider: Option<String>,
    #[serde(default)]
    model_id: Option<String>,
    #[serde(default)]
    effect: Option<String>,
    #[serde(default)]
    attached_skills: Vec<String>,
    #[serde(default)]
    assistant_count: Option<u8>,
    #[serde(default)]
    assistant_provider: Option<String>,
    #[serde(default)]
    assistant_model_id: Option<String>,
    #[serde(default)]
    assistant_effect: Option<String>,
    #[serde(default)]
    assistant_skills: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTriadSeats {
    a: String,
    moderator: String,
    b: String,
    #[serde(default)]
    c: Option<String>,
    #[serde(default)]
    d: Option<String>,
    #[serde(default)]
    e: Option<String>,
    #[serde(default)]
    extra_debaters: Vec<String>,
}

/// List all built-in and custom `.toml` personas sorted deterministically.
pub(crate) fn list_personas(
    data_root: &Path,
) -> Result<Vec<DiscussionPersonaItemWire>, PersonaRegistryError> {
    let catalog = load_catalog(data_root)?;
    let mut builtins = Vec::new();
    let mut custom = Vec::new();
    for item in catalog.into_values() {
        if item.built_in {
            builtins.push(item);
        } else {
            custom.push(item);
        }
    }
    builtins.sort_by(|left, right| left.persona_id.cmp(&right.persona_id));
    custom.sort_by(|left, right| {
        right
            .updated_at_ms
            .cmp(&left.updated_at_ms)
            .then_with(|| left.persona_id.cmp(&right.persona_id))
    });
    builtins.extend(custom);
    Ok(builtins)
}

/// Validate and persist a custom `.toml` persona under `<data_root>/personas/<id>.toml`.
pub(crate) fn upsert_persona(
    data_root: &Path,
    req: &UpsertDiscussionPersonaRequest,
) -> Result<DiscussionPersonaItemWire, PersonaRegistryError> {
    let model_catalog = active_model_catalog();
    upsert_persona_in(&model_catalog, data_root, req)
}

pub(crate) fn upsert_persona_in(
    model_catalog: &ModelCatalog,
    data_root: &Path,
    req: &UpsertDiscussionPersonaRequest,
) -> Result<DiscussionPersonaItemWire, PersonaRegistryError> {
    if let Some(ref file_name) = req.file_name {
        validate_upload_file_name(file_name)?;
    }
    let trimmed_toml = req.toml_content.trim();
    if trimmed_toml.is_empty() || req.toml_content.len() > MAX_PERSONA_BYTES {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona TOML content must be non-empty and at most 32 KiB.",
        ));
    }
    if req.toml_content.contains('\0') {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona TOML content contains disallowed NUL bytes.",
        ));
    }

    let raw = parse_raw_persona(req.toml_content.as_str())?;
    if is_builtin_id(&raw.id) {
        return Err(PersonaRegistryError::InvalidInput(
            "Built-in personas cannot be overwritten.",
        ));
    }

    let catalog = load_catalog_in(model_catalog, data_root)?;
    let mut item = validate_raw_persona_in(model_catalog, raw, false, 0)?;
    if is_builtin_id(&item.persona_id) {
        return Err(PersonaRegistryError::InvalidInput(
            "Built-in personas cannot be overwritten.",
        ));
    }
    if matches!(
        item.role_scope,
        DiscussionPersonaRoleScope::Triad | DiscussionPersonaRoleScope::Pack
    ) {
        let Some(ref seats) = item.seats else {
            return Err(PersonaRegistryError::InvalidInput(
                "Triad or pack persona requires [seats] configuration.",
            ));
        };
        if seats.a == item.persona_id
            || seats.moderator == item.persona_id
            || seats.b == item.persona_id
            || seats.extra_debaters.iter().any(|id| id == &item.persona_id)
        {
            return Err(PersonaRegistryError::InvalidInput(
                "Triad or pack [seats] cannot reference itself.",
            ));
        }
        validate_triad_seat_refs(&catalog, seats)?;
    }

    let personas_dir = ensure_personas_dir(data_root)?;
    let target_path = personas_dir.join(format!("{}.toml", item.persona_id));
    ensure_not_symlink_if_exists(&target_path)?;
    let already_exists = catalog.contains_key(&item.persona_id) || target_path.exists();
    if already_exists && !req.overwrite {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona ID already exists; existing personas cannot be overwritten.",
        ));
    }
    if !already_exists {
        let custom_count = catalog.values().filter(|entry| !entry.built_in).count();
        if custom_count >= MAX_CUSTOM_PERSONAS {
            return Err(PersonaRegistryError::InvalidInput(
                "Custom persona limit reached (max 256).",
            ));
        }
    }

    write_atomic_toml(&personas_dir, &target_path, req.toml_content.as_str())?;
    item.updated_at_ms = read_updated_at_ms(&target_path);
    Ok(item)
}

/// Delete a custom `.toml` persona by `persona_id`. Rejects built-in or invalid IDs with 400, missing with 404.
pub(crate) fn delete_persona(
    data_root: &Path,
    persona_id: &str,
) -> Result<DiscussionPersonaDeleteResponse, PersonaRegistryError> {
    let normalized = validate_persona_id(persona_id)?;
    if is_builtin_id(&normalized) {
        return Err(PersonaRegistryError::InvalidInput(
            "Built-in personas cannot be deleted.",
        ));
    }
    let personas_dir = personas_root(data_root)?;
    if !personas_dir.exists() {
        return Err(PersonaRegistryError::NotFound);
    }
    ensure_safe_dir_existing(&personas_dir)?;
    let target_path = personas_dir.join(format!("{normalized}.toml"));
    let meta = fs::symlink_metadata(&target_path).map_err(|err| {
        if err.kind() == std::io::ErrorKind::NotFound {
            PersonaRegistryError::NotFound
        } else {
            PersonaRegistryError::IoFailure
        }
    })?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona file path is invalid or symlinked.",
        ));
    }
    fs::remove_file(&target_path).map_err(|_| PersonaRegistryError::IoFailure)?;
    Ok(DiscussionPersonaDeleteResponse {
        persona_id: normalized,
        deleted: true,
    })
}

/// Resolve optional requested persona IDs/pack into an immutable snapshot for prompt injection.
#[allow(clippy::too_many_lines)]
pub(crate) fn resolve_requested_personas(
    data_root: &Path,
    requested: Option<&DiscussionRequestedPersonasWire>,
) -> Result<DiscussionAppliedPersonasWire, PersonaRegistryError> {
    let Some(req) = requested else {
        return Ok(DiscussionAppliedPersonasWire::default());
    };
    let a_id = normalize_optional_id(req.a.as_deref())?;
    let mod_id = normalize_optional_id(req.moderator.as_deref())?;
    let b_id = normalize_optional_id(req.b.as_deref())?;
    let c_id = normalize_optional_id(req.c.as_deref())?;
    let d_id = normalize_optional_id(req.d.as_deref())?;
    let e_id = normalize_optional_id(req.e.as_deref())?;
    let triad_id = normalize_optional_id(req.triad_persona_id.as_deref())?;

    if a_id.is_none()
        && mod_id.is_none()
        && b_id.is_none()
        && c_id.is_none()
        && d_id.is_none()
        && e_id.is_none()
        && triad_id.is_none()
    {
        return Ok(DiscussionAppliedPersonasWire::default());
    }

    let catalog = load_catalog(data_root)?;
    let mut triad_resolved = DiscussionAppliedPersonasWire::default();
    if let Some(ref tid) = triad_id {
        let triad = catalog.get(tid).ok_or(PersonaRegistryError::InvalidInput(
            "Requested triad persona was not found.",
        ))?;
        if !matches!(
            triad.role_scope,
            DiscussionPersonaRoleScope::Triad | DiscussionPersonaRoleScope::Pack
        ) {
            return Err(PersonaRegistryError::InvalidInput(
                "Requested triadPersonaId does not have roleScope = \"triad\" or \"pack\".",
            ));
        }
        let seats = triad
            .seats
            .as_ref()
            .ok_or(PersonaRegistryError::InvalidInput(
                "Triad persona is missing [seats] mapping.",
            ))?;
        triad_resolved.a = Some(resolve_triad_seat_entry(
            &catalog,
            tid,
            &triad.display_name,
            &seats.a,
            DiscussionParticipantRole::A,
            "참가자 A",
        )?);
        triad_resolved.moderator = Some(resolve_triad_seat_entry(
            &catalog,
            tid,
            &triad.display_name,
            &seats.moderator,
            DiscussionParticipantRole::Moderator,
            "중재자",
        )?);
        triad_resolved.b = Some(resolve_triad_seat_entry(
            &catalog,
            tid,
            &triad.display_name,
            &seats.b,
            DiscussionParticipantRole::B,
            "참가자 B",
        )?);
        if let Some(ref c_val) = seats.c {
            triad_resolved.c = Some(resolve_triad_seat_entry(
                &catalog,
                tid,
                &triad.display_name,
                c_val,
                DiscussionParticipantRole::C,
                "참가자 C",
            )?);
        }
        if let Some(ref d_val) = seats.d {
            triad_resolved.d = Some(resolve_triad_seat_entry(
                &catalog,
                tid,
                &triad.display_name,
                d_val,
                DiscussionParticipantRole::D,
                "참가자 D",
            )?);
        }
        if let Some(ref e_val) = seats.e {
            triad_resolved.e = Some(resolve_triad_seat_entry(
                &catalog,
                tid,
                &triad.display_name,
                e_val,
                DiscussionParticipantRole::E,
                "참가자 E",
            )?);
        }
    }

    Ok(DiscussionAppliedPersonasWire {
        a: match resolve_single_seat(&catalog, a_id.as_deref(), DiscussionParticipantRole::A)? {
            Some(explicit) => Some(explicit),
            None => triad_resolved.a,
        },
        moderator: match resolve_single_seat(
            &catalog,
            mod_id.as_deref(),
            DiscussionParticipantRole::Moderator,
        )? {
            Some(explicit) => Some(explicit),
            None => triad_resolved.moderator,
        },
        b: match resolve_single_seat(&catalog, b_id.as_deref(), DiscussionParticipantRole::B)? {
            Some(explicit) => Some(explicit),
            None => triad_resolved.b,
        },
        c: match resolve_single_seat(&catalog, c_id.as_deref(), DiscussionParticipantRole::C)? {
            Some(explicit) => Some(explicit),
            None => triad_resolved.c,
        },
        d: match resolve_single_seat(&catalog, d_id.as_deref(), DiscussionParticipantRole::D)? {
            Some(explicit) => Some(explicit),
            None => triad_resolved.d,
        },
        e: match resolve_single_seat(&catalog, e_id.as_deref(), DiscussionParticipantRole::E)? {
            Some(explicit) => Some(explicit),
            None => triad_resolved.e,
        },
    })
}

fn resolve_triad_seat_entry(
    catalog: &BTreeMap<String, DiscussionPersonaItemWire>,
    triad_id: &str,
    triad_display_name: &str,
    seat_value: &str,
    seat_role: DiscussionParticipantRole,
    seat_label: &str,
) -> Result<DiscussionAppliedPersonaWire, PersonaRegistryError> {
    if let Some(target) = catalog.get(seat_value) {
        if !is_scope_compatible(target.role_scope, seat_role) {
            return Err(PersonaRegistryError::InvalidInput(
                "Triad [seats] references a persona with incompatible roleScope.",
            ));
        }
        if target.instructions.trim().is_empty() {
            return Err(PersonaRegistryError::InvalidInput(
                "Selected seat persona has empty instructions.",
            ));
        }
        return Ok(DiscussionAppliedPersonaWire {
            persona_id: target.persona_id.clone(),
            display_name: target.display_name.clone(),
            instructions: target.instructions.clone(),
        });
    }
    if validate_persona_id(seat_value).is_ok() {
        return Err(PersonaRegistryError::InvalidInput(
            "Triad [seats] references an unknown persona id.",
        ));
    }
    let instructions =
        validate_bounded_text(seat_value, MAX_PERSONA_INSTRUCTIONS_CHARS, "instructions")?;
    Ok(DiscussionAppliedPersonaWire {
        persona_id: format!("{triad_id}:{}", seat_role_slug(seat_role)),
        display_name: format!("{triad_display_name} · {seat_label}"),
        instructions,
    })
}

const fn seat_role_slug(role: DiscussionParticipantRole) -> &'static str {
    role.as_slug()
}

fn resolve_single_seat(
    catalog: &BTreeMap<String, DiscussionPersonaItemWire>,
    persona_id: Option<&str>,
    seat_role: DiscussionParticipantRole,
) -> Result<Option<DiscussionAppliedPersonaWire>, PersonaRegistryError> {
    let Some(pid) = persona_id else {
        return Ok(None);
    };
    let item = catalog.get(pid).ok_or(PersonaRegistryError::InvalidInput(
        "Requested persona was not found.",
    ))?;
    if !is_scope_compatible(item.role_scope, seat_role) {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona roleScope is incompatible with the target seat.",
        ));
    }
    if item.instructions.trim().is_empty() {
        return Err(PersonaRegistryError::InvalidInput(
            "Selected seat persona has empty instructions.",
        ));
    }
    Ok(Some(DiscussionAppliedPersonaWire {
        persona_id: item.persona_id.clone(),
        display_name: item.display_name.clone(),
        instructions: item.instructions.clone(),
    }))
}

fn validate_triad_seat_refs(
    catalog: &BTreeMap<String, DiscussionPersonaItemWire>,
    seats: &DiscussionTriadPersonaSeatsWire,
) -> Result<(), PersonaRegistryError> {
    let mut entries: Vec<(&str, DiscussionParticipantRole)> = vec![
        (seats.a.as_str(), DiscussionParticipantRole::A),
        (
            seats.moderator.as_str(),
            DiscussionParticipantRole::Moderator,
        ),
        (seats.b.as_str(), DiscussionParticipantRole::B),
    ];
    if let Some(ref c) = seats.c {
        entries.push((c.as_str(), DiscussionParticipantRole::C));
    }
    if let Some(ref d) = seats.d {
        entries.push((d.as_str(), DiscussionParticipantRole::D));
    }
    if let Some(ref e) = seats.e {
        entries.push((e.as_str(), DiscussionParticipantRole::E));
    }
    for (seat_value, role) in entries {
        if let Some(target) = catalog.get(seat_value) {
            if !is_scope_compatible(target.role_scope, role) {
                return Err(PersonaRegistryError::InvalidInput(
                    "Triad or pack [seats] references a persona with incompatible roleScope.",
                ));
            }
        } else if validate_persona_id(seat_value).is_ok() {
            return Err(PersonaRegistryError::InvalidInput(
                "Triad or pack [seats] references an unknown persona id.",
            ));
        } else {
            validate_bounded_text(seat_value, MAX_PERSONA_INSTRUCTIONS_CHARS, "instructions")?;
        }
    }
    if !seats.extra_debaters.is_empty() {
        return Err(PersonaRegistryError::InvalidInput(
            "Triad/pack [seats] uses explicit optional c, d, e seats; extra_debaters is not allowed.",
        ));
    }
    Ok(())
}

const fn is_scope_compatible(
    scope: DiscussionPersonaRoleScope,
    seat: DiscussionParticipantRole,
) -> bool {
    matches!(
        (scope, seat),
        (DiscussionPersonaRoleScope::Any, _)
            | (
                DiscussionPersonaRoleScope::Debater,
                DiscussionParticipantRole::A
                    | DiscussionParticipantRole::B
                    | DiscussionParticipantRole::C
                    | DiscussionParticipantRole::D
                    | DiscussionParticipantRole::E
            )
            | (DiscussionPersonaRoleScope::A, DiscussionParticipantRole::A)
            | (
                DiscussionPersonaRoleScope::Moderator,
                DiscussionParticipantRole::Moderator
            )
            | (DiscussionPersonaRoleScope::B, DiscussionParticipantRole::B)
            | (DiscussionPersonaRoleScope::C, DiscussionParticipantRole::C)
            | (DiscussionPersonaRoleScope::D, DiscussionParticipantRole::D)
            | (DiscussionPersonaRoleScope::E, DiscussionParticipantRole::E)
    )
}

fn load_catalog(
    data_root: &Path,
) -> Result<BTreeMap<String, DiscussionPersonaItemWire>, PersonaRegistryError> {
    let model_catalog = active_model_catalog();
    load_catalog_in(&model_catalog, data_root)
}

fn load_catalog_in(
    model_catalog: &ModelCatalog,
    data_root: &Path,
) -> Result<BTreeMap<String, DiscussionPersonaItemWire>, PersonaRegistryError> {
    let mut catalog = BTreeMap::new();
    for raw_toml in BUILTIN_PERSONA_TOMLS {
        let raw = parse_raw_persona(raw_toml)?;
        let item = validate_raw_persona_in(model_catalog, raw, true, BUILTIN_UPDATED_AT_MS)?;
        catalog.insert(item.persona_id.clone(), item);
    }

    let personas_dir = personas_root(data_root)?;
    if !personas_dir.exists() {
        return Ok(catalog);
    }
    ensure_safe_dir_existing(&personas_dir)?;

    let entries = fs::read_dir(&personas_dir).map_err(|_| PersonaRegistryError::IoFailure)?;
    let mut seen = HashSet::new();
    for entry_res in entries {
        let Ok(entry) = entry_res else { continue };
        let path = entry.path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("toml") {
            continue;
        }
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() || !meta.is_file() {
            continue;
        }
        let Ok(raw_text) = read_bounded_utf8(&path, MAX_PERSONA_BYTES) else {
            continue;
        };
        let Ok(raw) = parse_raw_persona(&raw_text) else {
            continue;
        };
        if is_builtin_id(&raw.id) || !seen.insert(raw.id.clone()) {
            continue;
        }
        let updated_at_ms = read_updated_at_ms(&path);
        if let Ok(item) = validate_raw_persona_in(model_catalog, raw, false, updated_at_ms) {
            catalog.insert(item.persona_id.clone(), item);
            if seen.len() >= MAX_CUSTOM_PERSONAS {
                break;
            }
        }
    }
    Ok(catalog)
}

fn parse_raw_persona(source: &str) -> Result<RawPersonaToml, PersonaRegistryError> {
    toml::from_str::<RawPersonaToml>(source).map_err(|_| {
        PersonaRegistryError::InvalidInput(
            "Persona TOML is malformed or contains unknown/missing fields.",
        )
    })
}

fn validate_raw_persona_in(
    model_catalog: &ModelCatalog,
    raw: RawPersonaToml,
    built_in: bool,
    updated_at_ms: i64,
) -> Result<DiscussionPersonaItemWire, PersonaRegistryError> {
    if raw.schema_version != EXPECTED_PERSONA_SCHEMA_VERSION {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona schema_version must be 1.",
        ));
    }
    let persona_id = validate_persona_id(&raw.id)?;
    let display_name = validate_bounded_text(&raw.display_name, 120, "display_name")?;
    let description = validate_bounded_text(&raw.description, 500, "description")?;
    let binding = validate_default_model_binding(model_catalog, &raw)?;
    let categories = normalize_persona_categories(raw.categories, raw.role_scope, built_in);

    match raw.role_scope {
        DiscussionPersonaRoleScope::Triad | DiscussionPersonaRoleScope::Pack => {
            let raw_seats = raw.seats.ok_or(PersonaRegistryError::InvalidInput(
                "Triad or pack persona must define [seats] with a, moderator, and b.",
            ))?;
            let seats = validate_pack_seats(&raw_seats)?;
            let pack_defaults = validate_pack_defaults(raw.pack_defaults.as_ref())?;
            let seat_configs =
                validate_pack_seat_configs(model_catalog, &raw.seat_configs, &seats)?;
            let instructions = validate_optional_pack_instructions(raw.instructions)?;
            Ok(DiscussionPersonaItemWire {
                persona_id,
                display_name,
                description,
                role_scope: raw.role_scope,
                categories,
                instructions,
                seats: Some(seats),
                default_profile: binding.profile,
                default_provider: binding.provider,
                default_model: binding.model,
                default_effect: binding.effect,
                pack_defaults,
                seat_configs,
                built_in,
                updated_at_ms,
            })
        }
        DiscussionPersonaRoleScope::Any
        | DiscussionPersonaRoleScope::Debater
        | DiscussionPersonaRoleScope::A
        | DiscussionPersonaRoleScope::Moderator
        | DiscussionPersonaRoleScope::B
        | DiscussionPersonaRoleScope::C
        | DiscussionPersonaRoleScope::D
        | DiscussionPersonaRoleScope::E => {
            if raw.seats.is_some() {
                return Err(PersonaRegistryError::InvalidInput(
                    "Only role_scope = \"triad\" or \"pack\" may specify [seats].",
                ));
            }
            if raw.pack_defaults.is_some() || !raw.seat_configs.is_empty() {
                return Err(PersonaRegistryError::InvalidInput(
                    "Only role_scope = \"triad\" or \"pack\" may specify [pack_defaults] or [[seat_configs]].",
                ));
            }
            let raw_inst = raw.instructions.ok_or(PersonaRegistryError::InvalidInput(
                "Non-triad/non-pack persona must define non-empty instructions.",
            ))?;
            let instructions =
                validate_bounded_text(&raw_inst, MAX_PERSONA_INSTRUCTIONS_CHARS, "instructions")?;
            Ok(DiscussionPersonaItemWire {
                persona_id,
                display_name,
                description,
                role_scope: raw.role_scope,
                categories,
                instructions,
                seats: None,
                default_profile: binding.profile,
                default_provider: binding.provider,
                default_model: binding.model,
                default_effect: binding.effect,
                pack_defaults: None,
                seat_configs: Vec::new(),
                built_in,
                updated_at_ms,
            })
        }
    }
}

fn validate_optional_pack_instructions(
    raw_instructions: Option<String>,
) -> Result<String, PersonaRegistryError> {
    match raw_instructions {
        Some(raw_inst) => {
            let trimmed = raw_inst.trim().to_owned();
            if trimmed.chars().count() > MAX_PERSONA_INSTRUCTIONS_CHARS
                || trimmed.chars().any(|ch| ch == '\0')
            {
                return Err(PersonaRegistryError::InvalidInput(
                    "Persona instructions exceed bounds or contain NUL bytes.",
                ));
            }
            Ok(trimmed)
        }
        None => Ok(String::new()),
    }
}

struct ValidatedPersonaModelBinding {
    profile: Option<String>,
    provider: Option<String>,
    model: Option<String>,
    effect: Option<String>,
}

fn normalize_persona_categories(
    categories: Vec<String>,
    role_scope: DiscussionPersonaRoleScope,
    built_in: bool,
) -> Vec<String> {
    let cleaned: Vec<String> = categories
        .into_iter()
        .map(|c| c.trim().to_owned())
        .filter(|c| !c.is_empty() && c.chars().count() <= 64 && !c.contains('\0'))
        .take(8)
        .collect();
    if cleaned.is_empty() {
        if built_in {
            vec!["소프트웨어·개발".to_owned()]
        } else if role_scope == DiscussionPersonaRoleScope::Moderator {
            vec!["범용·중재".to_owned()]
        } else {
            vec!["미분류".to_owned()]
        }
    } else {
        cleaned
    }
}

fn validate_optional_binding_token(
    raw: Option<&str>,
    max_chars: usize,
    err_msg: &'static str,
) -> Result<Option<String>, PersonaRegistryError> {
    let Some(value) = raw else {
        return Ok(None);
    };
    let trimmed = value.trim();
    if trimmed.is_empty()
        || trimmed.chars().count() > max_chars
        || trimmed.chars().any(char::is_control)
    {
        return Err(PersonaRegistryError::InvalidInput(err_msg));
    }
    Ok(Some(trimmed.to_owned()))
}

fn parse_cli_engine(provider: &str) -> Option<CliEngine> {
    match provider {
        "codex" => Some(CliEngine::Codex),
        "agy" => Some(CliEngine::Agy),
        "claude" => Some(CliEngine::Claude),
        _ => None,
    }
}

fn is_provider_model_compatible_fallback(provider: &str, model: &str) -> bool {
    let lower = model.to_ascii_lowercase();
    match provider {
        "codex" => {
            !lower.starts_with("claude-")
                && !lower.starts_with("gemini-")
                && !lower.starts_with("agy/")
        }
        "agy" => {
            lower.starts_with("claude-")
                || lower.starts_with("gemini-")
                || lower.starts_with("agy/claude-")
                || lower.starts_with("agy/gemini-")
        }
        "claude" => lower.starts_with("claude-"),
        _ => false,
    }
}

fn is_provider_model_compatible_in(
    model_catalog: &ModelCatalog,
    provider: &str,
    model: &str,
) -> bool {
    let Some(engine) = parse_cli_engine(provider) else {
        return false;
    };
    let trimmed = model.trim();
    if model_catalog
        .models
        .iter()
        .any(|spec| spec.id.eq_ignore_ascii_case(trimmed) && spec.provider == engine)
    {
        return true;
    }
    if model_catalog
        .models
        .iter()
        .any(|spec| spec.id.eq_ignore_ascii_case(trimmed))
        && !matches!(engine, CliEngine::Agy)
    {
        return false;
    }
    is_provider_model_compatible_fallback(provider, trimmed)
}

fn parse_runner_provider(provider: &str) -> Option<RunnerProvider> {
    match provider {
        "codex" => Some(RunnerProvider::Codex),
        "agy" => Some(RunnerProvider::Agy),
        "claude" => Some(RunnerProvider::Claude),
        _ => None,
    }
}

fn is_valid_effort_for_model_in(
    model_catalog: &ModelCatalog,
    provider: Option<&str>,
    model_id: Option<&str>,
    effect: &str,
) -> bool {
    if !model_catalog
        .effect_titles
        .keys()
        .any(|key| key.eq_ignore_ascii_case(effect))
    {
        return false;
    }
    let Some(raw_model) = model_id else {
        return true;
    };
    let provider_hint = provider.and_then(parse_cli_engine);
    if let Some(spec) = find_benchmark_model_in(model_catalog, raw_model, provider_hint) {
        return spec
            .effects
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(effect));
    }
    true
}

fn validate_model_binding_fields(
    model_catalog: &ModelCatalog,
    raw_profile: Option<&str>,
    raw_provider: Option<&str>,
    raw_model: Option<&str>,
    raw_effect: Option<&str>,
) -> Result<ValidatedPersonaModelBinding, PersonaRegistryError> {
    let profile = validate_optional_binding_token(
        raw_profile,
        128,
        "Persona default_profile must be 1..=128 non-control characters.",
    )?;
    let provider = validate_optional_binding_token(
        raw_provider,
        32,
        "Persona default_provider must be one of codex, agy, or claude.",
    )?
    .map(|value| value.to_ascii_lowercase());
    let model = validate_optional_binding_token(
        raw_model,
        128,
        "Persona default_model must be 1..=128 non-control characters.",
    )?;
    let effect = validate_optional_binding_token(
        raw_effect,
        64,
        "Persona default_effect must be a valid effort token.",
    )?
    .map(|value| value.to_ascii_lowercase());

    if profile.is_some() && model.is_some() {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona cannot set both default_profile and default_model.",
        ));
    }
    if (provider.is_some() || effect.is_some()) && model.is_none() {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona default_provider and default_effect require default_model.",
        ));
    }
    if let Some(ref provider_name) = provider
        && parse_runner_provider(provider_name).is_none()
    {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona default_provider must be one of codex, agy, or claude.",
        ));
    }
    if let Some(ref model_id) = model {
        if heterarchy_orchestration_sessions::is_retired_model_id(model_id) {
            return Err(PersonaRegistryError::InvalidInput(
                "Persona default_model references a retired model.",
            ));
        }
        if let Some(ref provider_name) = provider
            && !is_provider_model_compatible_in(model_catalog, provider_name, model_id)
        {
            return Err(PersonaRegistryError::InvalidInput(
                "Persona default_model is incompatible with default_provider.",
            ));
        }
    }
    if let Some(ref effort) = effect
        && !is_valid_effort_for_model_in(
            model_catalog,
            provider.as_deref(),
            model.as_deref(),
            effort,
        )
    {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona default_effect is not a supported effect in the active model catalog.",
        ));
    }

    Ok(ValidatedPersonaModelBinding {
        profile,
        provider,
        model,
        effect,
    })
}

fn validate_default_model_binding(
    model_catalog: &ModelCatalog,
    raw: &RawPersonaToml,
) -> Result<ValidatedPersonaModelBinding, PersonaRegistryError> {
    validate_model_binding_fields(
        model_catalog,
        raw.default_profile.as_deref(),
        raw.default_provider.as_deref(),
        raw.default_model.as_deref(),
        raw.default_effect.as_deref(),
    )
}

fn validate_pack_defaults(
    raw_defaults: Option<&RawPackDefaultsToml>,
) -> Result<Option<DiscussionPackDefaultsWire>, PersonaRegistryError> {
    let Some(raw) = raw_defaults else {
        return Ok(None);
    };
    let moderator_prompt_id = validate_optional_binding_token(
        raw.moderator_prompt_id.as_deref(),
        64,
        "Pack [pack_defaults].moderator_prompt_id must be 1..=64 non-control characters.",
    )?;
    if let Some(max_rounds) = raw.max_rounds
        && !(MIN_PACK_MAX_ROUNDS..=MAX_PACK_MAX_ROUNDS).contains(&max_rounds)
    {
        return Err(PersonaRegistryError::InvalidInput(
            "Pack [pack_defaults].max_rounds must be between 2 and 6.",
        ));
    }
    if moderator_prompt_id.is_none()
        && raw.max_rounds.is_none()
        && raw.enable_web_search.is_none()
        && raw.round1_mode.is_none()
    {
        return Ok(None);
    }
    Ok(Some(DiscussionPackDefaultsWire {
        moderator_prompt_id,
        max_rounds: raw.max_rounds,
        enable_web_search: raw.enable_web_search,
        round1_mode: raw.round1_mode,
    }))
}

fn validate_pack_seat_configs(
    model_catalog: &ModelCatalog,
    raw_configs: &[RawPackSeatConfigToml],
    seats: &DiscussionTriadPersonaSeatsWire,
) -> Result<Vec<DiscussionPackSeatConfigWire>, PersonaRegistryError> {
    if raw_configs.len() > MAX_PACK_SEAT_CONFIGS {
        return Err(PersonaRegistryError::InvalidInput(
            "Pack [[seat_configs]] supports at most 6 entries (moderator, a, b, c, d, e).",
        ));
    }
    let mut seen_seats = HashSet::with_capacity(raw_configs.len());
    let mut validated = Vec::with_capacity(raw_configs.len());
    for raw_cfg in raw_configs {
        let cfg = validate_single_pack_seat_config(model_catalog, raw_cfg, seats)?;
        if !seen_seats.insert(cfg.seat.clone()) {
            return Err(PersonaRegistryError::InvalidInput(
                "Pack [[seat_configs]] cannot contain duplicate seat entries.",
            ));
        }
        validated.push(cfg);
    }
    Ok(validated)
}

fn resolve_pack_seat_slot<'a>(
    raw_seat: &str,
    seats: &'a DiscussionTriadPersonaSeatsWire,
) -> Result<(String, &'a str, bool), PersonaRegistryError> {
    let trimmed = raw_seat.trim();
    match trimmed {
        "moderator" => Ok((trimmed.to_owned(), seats.moderator.as_str(), true)),
        "a" => Ok((trimmed.to_owned(), seats.a.as_str(), false)),
        "b" => Ok((trimmed.to_owned(), seats.b.as_str(), false)),
        "c" => seats
            .c
            .as_deref()
            .map(|val| (trimmed.to_owned(), val, false))
            .ok_or(PersonaRegistryError::InvalidInput(
                "Pack [[seat_configs]] references seat 'c', which is not configured in [seats].",
            )),
        "d" => seats
            .d
            .as_deref()
            .map(|val| (trimmed.to_owned(), val, false))
            .ok_or(PersonaRegistryError::InvalidInput(
                "Pack [[seat_configs]] references seat 'd', which is not configured in [seats].",
            )),
        "e" => seats
            .e
            .as_deref()
            .map(|val| (trimmed.to_owned(), val, false))
            .ok_or(PersonaRegistryError::InvalidInput(
                "Pack [[seat_configs]] references seat 'e', which is not configured in [seats].",
            )),
        _ => Err(PersonaRegistryError::InvalidInput(
            "Pack [[seat_configs]].seat must be one of moderator, a, b, c, d, or e.",
        )),
    }
}

fn validate_pack_skill_list(
    raw_skills: &[String],
    err_msg: &'static str,
) -> Result<Vec<String>, PersonaRegistryError> {
    if raw_skills.len() > MAX_PACK_SEAT_SKILLS {
        return Err(PersonaRegistryError::InvalidInput(err_msg));
    }
    let mut skills = Vec::with_capacity(raw_skills.len());
    for raw_skill in raw_skills {
        let trimmed = raw_skill.trim();
        if trimmed.is_empty()
            || trimmed.chars().count() > MAX_PACK_SKILL_CHARS
            || trimmed.chars().any(char::is_control)
        {
            return Err(PersonaRegistryError::InvalidInput(err_msg));
        }
        skills.push(trimmed.to_owned());
    }
    Ok(skills)
}

fn is_allowed_pack_assistant_model_in(
    model_catalog: &ModelCatalog,
    provider: Option<&str>,
    model_id: &str,
) -> bool {
    if heterarchy_orchestration_sessions::is_retired_model_id(model_id) {
        return false;
    }
    if let Some(provider_name) = provider {
        let Some(runner_provider) = parse_runner_provider(provider_name) else {
            return false;
        };
        return is_provider_model_compatible_in(model_catalog, provider_name, model_id)
            && is_allowed_discussion_assistant_model_in(model_catalog, runner_provider, model_id);
    }
    [
        ("codex", RunnerProvider::Codex),
        ("agy", RunnerProvider::Agy),
        ("claude", RunnerProvider::Claude),
    ]
    .into_iter()
    .any(|(provider_name, runner_provider)| {
        is_provider_model_compatible_in(model_catalog, provider_name, model_id)
            && is_allowed_discussion_assistant_model_in(model_catalog, runner_provider, model_id)
    })
}

struct ValidatedSeatAssistantConfig {
    count: Option<u8>,
    provider: Option<String>,
    model_id: Option<String>,
    effect: Option<String>,
    skills: Vec<String>,
}

fn validate_seat_assistant_config(
    model_catalog: &ModelCatalog,
    is_moderator: bool,
    raw: &RawPackSeatConfigToml,
) -> Result<ValidatedSeatAssistantConfig, PersonaRegistryError> {
    if let Some(count) = raw.assistant_count
        && count > MAX_DISCUSSION_ASSISTANTS_PER_SEAT
    {
        return Err(PersonaRegistryError::InvalidInput(
            "Pack [[seat_configs]].assistant_count must be between 0 and 3.",
        ));
    }
    let provider = validate_optional_binding_token(
        raw.assistant_provider.as_deref(),
        32,
        "Pack [[seat_configs]].assistant_provider must be one of codex, agy, or claude.",
    )?
    .map(|value| value.to_ascii_lowercase());
    let model_id = validate_optional_binding_token(
        raw.assistant_model_id.as_deref(),
        128,
        "Pack [[seat_configs]].assistant_model_id must be 1..=128 non-control characters.",
    )?;
    let effect = validate_optional_binding_token(
        raw.assistant_effect.as_deref(),
        64,
        "Pack [[seat_configs]].assistant_effect must be a valid effort token.",
    )?
    .map(|value| value.to_ascii_lowercase());
    let skills = validate_pack_skill_list(
        &raw.assistant_skills,
        "Pack [[seat_configs]].assistant_skills supports at most 16 non-empty entries (1..=200 chars).",
    )?;

    if is_moderator
        && (raw.assistant_count.is_some_and(|count| count > 0)
            || provider.is_some()
            || model_id.is_some()
            || effect.is_some()
            || !skills.is_empty())
    {
        return Err(PersonaRegistryError::InvalidInput(
            "Moderator seat in [[seat_configs]] cannot configure assistants or assistant skills.",
        ));
    }
    if (provider.is_some() || effect.is_some()) && model_id.is_none() {
        return Err(PersonaRegistryError::InvalidInput(
            "Pack [[seat_configs]] assistant_provider and assistant_effect require assistant_model_id.",
        ));
    }
    if let Some(ref provider_name) = provider
        && parse_runner_provider(provider_name).is_none()
    {
        return Err(PersonaRegistryError::InvalidInput(
            "Pack [[seat_configs]].assistant_provider must be one of codex, agy, or claude.",
        ));
    }
    if let Some(ref assistant_model) = model_id
        && !is_allowed_pack_assistant_model_in(model_catalog, provider.as_deref(), assistant_model)
    {
        return Err(PersonaRegistryError::InvalidInput(
            "Pack [[seat_configs]].assistant_model_id is not an allowed Discussion assistant model.",
        ));
    }
    if let Some(ref assistant_effect) = effect
        && !is_valid_effort_for_model_in(
            model_catalog,
            provider.as_deref(),
            model_id.as_deref(),
            assistant_effect,
        )
    {
        return Err(PersonaRegistryError::InvalidInput(
            "Pack [[seat_configs]].assistant_effect is not a supported effect in the active model catalog.",
        ));
    }

    Ok(ValidatedSeatAssistantConfig {
        count: raw.assistant_count,
        provider,
        model_id,
        effect,
        skills,
    })
}

fn validate_single_pack_seat_config(
    model_catalog: &ModelCatalog,
    raw: &RawPackSeatConfigToml,
    seats: &DiscussionTriadPersonaSeatsWire,
) -> Result<DiscussionPackSeatConfigWire, PersonaRegistryError> {
    let (seat, expected_seat_value, is_moderator) = resolve_pack_seat_slot(&raw.seat, seats)?;
    let persona_id = match raw.persona_id.as_deref() {
        Some(raw_pid) => {
            let pid = validate_persona_id(raw_pid)?;
            if pid != expected_seat_value {
                return Err(PersonaRegistryError::InvalidInput(
                    "Pack [[seat_configs]].persona_id must match the corresponding [seats] persona ID.",
                ));
            }
            Some(pid)
        }
        None => None,
    };
    let model_binding = validate_model_binding_fields(
        model_catalog,
        raw.profile_id.as_deref(),
        raw.provider.as_deref(),
        raw.model_id.as_deref(),
        raw.effect.as_deref(),
    )?;
    let attached_skills = validate_pack_skill_list(
        &raw.attached_skills,
        "Pack [[seat_configs]].attached_skills supports at most 16 non-empty entries (1..=200 chars).",
    )?;
    let assistant = validate_seat_assistant_config(model_catalog, is_moderator, raw)?;

    Ok(DiscussionPackSeatConfigWire {
        seat,
        persona_id,
        profile_id: model_binding.profile,
        provider: model_binding.provider,
        model_id: model_binding.model,
        effect: model_binding.effect,
        attached_skills,
        assistant_count: assistant.count,
        assistant_provider: assistant.provider,
        assistant_model_id: assistant.model_id,
        assistant_effect: assistant.effect,
        assistant_skills: assistant.skills,
    })
}

fn validate_pack_seats(
    raw_seats: &RawTriadSeats,
) -> Result<DiscussionTriadPersonaSeatsWire, PersonaRegistryError> {
    if !raw_seats.extra_debaters.is_empty() {
        return Err(PersonaRegistryError::InvalidInput(
            "Triad/pack [seats] uses explicit optional c, d, e seats; extra_debaters is not allowed.",
        ));
    }
    let seat_a = validate_bounded_text(&raw_seats.a, MAX_PERSONA_INSTRUCTIONS_CHARS, "seats.a")?;
    let moderator = validate_bounded_text(
        &raw_seats.moderator,
        MAX_PERSONA_INSTRUCTIONS_CHARS,
        "seats.moderator",
    )?;
    let seat_b = validate_bounded_text(&raw_seats.b, MAX_PERSONA_INSTRUCTIONS_CHARS, "seats.b")?;
    let seat_c = raw_seats
        .c
        .as_deref()
        .map(|raw| validate_bounded_text(raw, MAX_PERSONA_INSTRUCTIONS_CHARS, "seats.c"))
        .transpose()?;
    let seat_d = raw_seats
        .d
        .as_deref()
        .map(|raw| validate_bounded_text(raw, MAX_PERSONA_INSTRUCTIONS_CHARS, "seats.d"))
        .transpose()?;
    let seat_e = raw_seats
        .e
        .as_deref()
        .map(|raw| validate_bounded_text(raw, MAX_PERSONA_INSTRUCTIONS_CHARS, "seats.e"))
        .transpose()?;
    if seat_d.is_some() && seat_c.is_none() {
        return Err(PersonaRegistryError::InvalidInput(
            "Pack [seats].d requires [seats].c to be configured.",
        ));
    }
    if seat_e.is_some() && (seat_c.is_none() || seat_d.is_none()) {
        return Err(PersonaRegistryError::InvalidInput(
            "Pack [seats].e requires [seats].c and [seats].d to be configured.",
        ));
    }
    let mut seen_debaters = HashSet::with_capacity(5);
    for seat_val in [
        Some(seat_a.as_str()),
        Some(seat_b.as_str()),
        seat_c.as_deref(),
        seat_d.as_deref(),
        seat_e.as_deref(),
    ]
    .into_iter()
    .flatten()
    {
        if !seen_debaters.insert(seat_val) {
            return Err(PersonaRegistryError::InvalidInput(
                "Pack [seats] cannot duplicate debater references across active debater seats.",
            ));
        }
    }
    Ok(DiscussionTriadPersonaSeatsWire {
        a: seat_a,
        moderator,
        b: seat_b,
        c: seat_c,
        d: seat_d,
        e: seat_e,
        extra_debaters: Vec::new(),
    })
}

fn validate_persona_id(raw: &str) -> Result<String, PersonaRegistryError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 64
        || !trimmed
            .chars()
            .next()
            .is_some_and(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit())
        || !trimmed
            .chars()
            .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '-' || ch == '_')
    {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona id must be 1..64 lowercase ASCII characters starting with [a-z0-9] using [a-z0-9_-].",
        ));
    }
    Ok(trimmed.to_owned())
}

fn normalize_optional_id(raw: Option<&str>) -> Result<Option<String>, PersonaRegistryError> {
    let Some(value) = raw else {
        return Ok(None);
    };
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    validate_persona_id(trimmed).map(Some)
}

fn validate_bounded_text(
    raw: &str,
    max_chars: usize,
    field: &str,
) -> Result<String, PersonaRegistryError> {
    let trimmed = raw.trim().to_owned();
    if trimmed.is_empty() || trimmed.chars().count() > max_chars || trimmed.contains('\0') {
        return Err(match field {
            "display_name" => {
                PersonaRegistryError::InvalidInput("Persona display_name is empty or invalid.")
            }
            "description" => {
                PersonaRegistryError::InvalidInput("Persona description is empty or invalid.")
            }
            _ => PersonaRegistryError::InvalidInput("Persona instructions are empty or invalid."),
        });
    }
    Ok(trimmed)
}

fn validate_upload_file_name(raw: &str) -> Result<(), PersonaRegistryError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    if trimmed.len() > 128
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains("..")
        || trimmed.chars().any(char::is_control)
        || !Path::new(trimmed)
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("toml"))
    {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona fileName must be a clean .toml file name without path separators.",
        ));
    }
    Ok(())
}

fn is_builtin_id(id: &str) -> bool {
    matches!(
        id,
        "pragmatic-builder"
            | "security-redteam"
            | "rfc-chief-architect"
            | "triad-adversarial-audit"
            | "minimalist-refactor-guardian"
            | "concurrency-recovery-auditor"
            | "neutral-steering-chair"
            | "triad-minimal-vs-invariants"
            | "startup-strategist"
            | "customer-validator"
            | "business-finance-analyst"
            | "sales-growth-strategist"
            | "product-ops-architect"
            | "competitive-strategy-analyst"
            | "business-neutral-moderator"
            | "roundtable-4-perspectives"
    )
}

fn personas_root(data_root: &Path) -> Result<PathBuf, PersonaRegistryError> {
    if data_root.as_os_str().is_empty() {
        return Err(PersonaRegistryError::IoFailure);
    }
    ensure_safe_dir_existing(data_root)?;
    Ok(data_root.join(PERSONAS_DIR_NAME))
}

fn ensure_personas_dir(data_root: &Path) -> Result<PathBuf, PersonaRegistryError> {
    let dir = personas_root(data_root)?;
    if let Ok(meta) = fs::symlink_metadata(&dir) {
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err(PersonaRegistryError::InvalidInput(
                "Personas directory path is symlinked or not a directory.",
            ));
        }
    } else {
        fs::create_dir_all(&dir).map_err(|_| PersonaRegistryError::IoFailure)?;
    }
    Ok(dir)
}

fn ensure_safe_dir_existing(path: &Path) -> Result<(), PersonaRegistryError> {
    let meta = fs::symlink_metadata(path).map_err(|_| PersonaRegistryError::IoFailure)?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona directory is symlinked or not a directory.",
        ));
    }
    Ok(())
}

fn ensure_not_symlink_if_exists(path: &Path) -> Result<(), PersonaRegistryError> {
    if let Ok(meta) = fs::symlink_metadata(path)
        && (meta.file_type().is_symlink() || !meta.is_file())
    {
        return Err(PersonaRegistryError::InvalidInput(
            "Target persona file is symlinked or not a regular file.",
        ));
    }
    Ok(())
}

fn read_bounded_utf8(path: &Path, maximum: usize) -> Result<String, PersonaRegistryError> {
    let file = File::open(path).map_err(|_| PersonaRegistryError::IoFailure)?;
    let limit = u64::try_from(maximum)
        .ok()
        .and_then(|v| v.checked_add(1))
        .ok_or(PersonaRegistryError::IoFailure)?;
    let mut bytes = Vec::with_capacity(maximum.min(8192));
    file.take(limit)
        .read_to_end(&mut bytes)
        .map_err(|_| PersonaRegistryError::IoFailure)?;
    if bytes.len() > maximum {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona file exceeds 32 KiB limit.",
        ));
    }
    String::from_utf8(bytes)
        .map_err(|_| PersonaRegistryError::InvalidInput("Persona file is not UTF-8."))
}

fn write_atomic_toml(
    personas_dir: &Path,
    target_path: &Path,
    content: &str,
) -> Result<(), PersonaRegistryError> {
    let tmp_path = personas_dir.join(format!(".tmp-persona-{}", Uuid::now_v7()));
    {
        let mut file = File::create(&tmp_path).map_err(|_| PersonaRegistryError::IoFailure)?;
        file.write_all(content.as_bytes())
            .map_err(|_| PersonaRegistryError::IoFailure)?;
        file.sync_all()
            .map_err(|_| PersonaRegistryError::IoFailure)?;
    }
    if let Err(_err) = fs::rename(&tmp_path, target_path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(PersonaRegistryError::IoFailure);
    }
    Ok(())
}

fn read_updated_at_ms(path: &Path) -> i64 {
    fs::metadata(path)
        .ok()
        .and_then(|meta| meta.modified().ok())
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .and_then(|elapsed| i64::try_from(elapsed.as_millis()).ok())
        .unwrap_or(BUILTIN_UPDATED_AT_MS)
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use super::*;

    type TestResult<T = ()> = Result<T, Box<dyn Error>>;

    struct TempDir(PathBuf);

    impl TempDir {
        fn create(label: &str) -> TestResult<Self> {
            let path = std::env::temp_dir().join(format!("{label}-{}", Uuid::now_v7()));
            fs::create_dir_all(&path)?;
            Ok(Self(path))
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn seeds_four_builtins_and_rejects_invalid_mutations() -> TestResult {
        let dir = TempDir::create("personas-contract")?;

        let seeded = list_personas(dir.path()).map_err(|err| format!("{err:?}"))?;
        assert_eq!(seeded.len(), 16);
        assert!(seeded.iter().all(|item| item.built_in));
        let ids: Vec<&str> = seeded.iter().map(|item| item.persona_id.as_str()).collect();
        for expected in [
            "pragmatic-builder",
            "security-redteam",
            "rfc-chief-architect",
            "triad-adversarial-audit",
            "minimalist-refactor-guardian",
            "concurrency-recovery-auditor",
            "neutral-steering-chair",
            "triad-minimal-vs-invariants",
            "startup-strategist",
            "customer-validator",
            "business-finance-analyst",
            "sales-growth-strategist",
            "product-ops-architect",
            "competitive-strategy-analyst",
            "business-neutral-moderator",
            "roundtable-4-perspectives",
        ] {
            assert!(
                ids.contains(&expected),
                "missing built-in persona {expected}"
            );
        }
        assert!(
            seeded.iter().all(|item| {
                !item.categories.is_empty() && !item.categories.iter().any(|cat| cat == "미분류")
            }),
            "built-in personas must have explicit fine-grained categories with zero 미분류"
        );
        let builtin_categories: HashSet<&str> = seeded
            .iter()
            .flat_map(|item| item.categories.iter().map(String::as_str))
            .collect();
        for expected_cat in [
            "소프트웨어·개발",
            "보안·복구",
            "창업·전략",
            "고객·성장",
            "운영·재무",
        ] {
            assert!(
                builtin_categories.contains(expected_cat),
                "missing built-in fine-grained category {expected_cat}"
            );
        }
        assert_eq!(
            normalize_persona_categories(Vec::new(), DiscussionPersonaRoleScope::Any, true),
            vec!["소프트웨어·개발".to_owned()]
        );
        assert_eq!(
            normalize_persona_categories(Vec::new(), DiscussionPersonaRoleScope::Moderator, false),
            vec!["범용·중재".to_owned()]
        );
        let promoted_startup = seeded
            .iter()
            .find(|item| item.persona_id == "startup-strategist")
            .ok_or("missing startup-strategist")?;
        assert!(promoted_startup.instructions.contains("[공통 토론 원칙]"));
        assert!(promoted_startup.instructions.contains("[고유 관점]"));
        let promoted_biz_mod = seeded
            .iter()
            .find(|item| item.persona_id == "business-neutral-moderator")
            .ok_or("missing business-neutral-moderator")?;
        assert!(
            promoted_biz_mod
                .instructions
                .contains("[역할: 창업·비즈니스 토론의 중립 진행자]")
        );
        let triad_resolved = resolve_requested_personas(
            dir.path(),
            Some(&DiscussionRequestedPersonasWire {
                triad_persona_id: Some("triad-minimal-vs-invariants".to_owned()),
                ..DiscussionRequestedPersonasWire::default()
            }),
        )
        .map_err(|err| format!("{err:?}"))?;
        assert_eq!(
            triad_resolved.a.as_ref().map(|p| p.persona_id.as_str()),
            Some("minimalist-refactor-guardian")
        );
        assert_eq!(
            triad_resolved
                .moderator
                .as_ref()
                .map(|p| p.persona_id.as_str()),
            Some("neutral-steering-chair")
        );
        assert_eq!(
            triad_resolved.b.as_ref().map(|p| p.persona_id.as_str()),
            Some("concurrency-recovery-auditor")
        );

        assert_eq!(
            delete_persona(dir.path(), "pragmatic-builder").err(),
            Some(PersonaRegistryError::InvalidInput(
                "Built-in personas cannot be deleted."
            ))
        );
        assert_eq!(
            upsert_persona(
                dir.path(),
                &UpsertDiscussionPersonaRequest {
                    file_name: None,
                    toml_content: r#"
schema_version = 1
id = "pragmatic-builder"
display_name = "Override"
description = "Nope"
role_scope = "any"
instructions = "Do not overwrite"
"#
                    .to_owned(),
                    overwrite: true,
                },
            )
            .err(),
            Some(PersonaRegistryError::InvalidInput(
                "Built-in personas cannot be overwritten."
            ))
        );
        assert_eq!(
            delete_persona(dir.path(), "missing-custom").err(),
            Some(PersonaRegistryError::NotFound)
        );
        assert!(matches!(
            upsert_persona(
                dir.path(),
                &UpsertDiscussionPersonaRequest {
                    file_name: None,
                    toml_content: r#"
schema_version = 1
id = "bad-unknown"
display_name = "Bad"
description = "Desc"
role_scope = "any"
instructions = "Valid"
unexpected = true
"#
                    .to_owned(),
                    overwrite: false,
                },
            ),
            Err(PersonaRegistryError::InvalidInput(_))
        ));
        assert!(matches!(
            upsert_persona(
                dir.path(),
                &UpsertDiscussionPersonaRequest {
                    file_name: None,
                    toml_content: format!(
                        "schema_version = 1\nid = \"huge\"\ndisplay_name = \"H\"\ndescription = \"D\"\nrole_scope = \"any\"\ninstructions = \"{}\"\n",
                        "x".repeat(MAX_PERSONA_BYTES + 1)
                    ),
                    overwrite: false,
                },
            ),
            Err(PersonaRegistryError::InvalidInput(_))
        ));
        assert!(matches!(
            upsert_persona(
                dir.path(),
                &UpsertDiscussionPersonaRequest {
                    file_name: Some("../escape.toml".to_owned()),
                    toml_content: r#"
schema_version = 1
id = "safe-id"
display_name = "Safe"
description = "Desc"
role_scope = "any"
instructions = "Valid"
"#
                    .to_owned(),
                    overwrite: false,
                },
            ),
            Err(PersonaRegistryError::InvalidInput(_))
        ));
        Ok(())
    }

    #[test]
    fn custom_persona_upsert_scope_resolution_and_delete() -> TestResult {
        let dir = TempDir::create("personas-custom-resolve")?;
        let custom = upsert_persona(
            dir.path(),
            &UpsertDiscussionPersonaRequest {
                file_name: Some("perf-hawk.toml".to_owned()),
                toml_content: r#"
schema_version = 1
id = "perf-hawk"
display_name = "성능 프로파일러"
description = "할당·락 경합·P99 지연을 분석합니다."
role_scope = "b"
instructions = "모든 경로의 O(N) 스캔과 불필요한 clone/allocation을 지적하라."
"#
                .to_owned(),
                overwrite: false,
            },
        )
        .map_err(|err| format!("{err:?}"))?;
        assert!(!custom.built_in);
        assert_eq!(custom.role_scope, DiscussionPersonaRoleScope::B);

        // Duplicate custom persona ID overwrite must fail closed when overwrite == false.
        assert_eq!(
            upsert_persona(
                dir.path(),
                &UpsertDiscussionPersonaRequest {
                    file_name: Some("perf-hawk.toml".to_owned()),
                    toml_content: r#"
schema_version = 1
id = "perf-hawk"
display_name = "덮어쓰기 시도"
description = "중복 ID 덮어쓰기 차단 확인"
role_scope = "debater"
instructions = "기존 페르소나를 덮어쓰지 않아야 한다."
"#
                    .to_owned(),
                    overwrite: false,
                },
            )
            .err(),
            Some(PersonaRegistryError::InvalidInput(
                "Persona ID already exists; existing personas cannot be overwritten."
            ))
        );

        // Role scope mismatch on seat A must fail.
        assert!(matches!(
            resolve_requested_personas(
                dir.path(),
                Some(&DiscussionRequestedPersonasWire {
                    a: Some("perf-hawk".to_owned()),
                    ..DiscussionRequestedPersonasWire::default()
                }),
            ),
            Err(PersonaRegistryError::InvalidInput(_))
        ));

        // Triad + explicit B override resolves cleanly.
        let resolved = resolve_requested_personas(
            dir.path(),
            Some(&DiscussionRequestedPersonasWire {
                b: Some("perf-hawk".to_owned()),
                triad_persona_id: Some("triad-adversarial-audit".to_owned()),
                ..DiscussionRequestedPersonasWire::default()
            }),
        )
        .map_err(|err| format!("{err:?}"))?;
        assert_eq!(
            resolved.a.as_ref().map(|p| p.persona_id.as_str()),
            Some("pragmatic-builder")
        );
        assert_eq!(
            resolved.moderator.as_ref().map(|p| p.persona_id.as_str()),
            Some("rfc-chief-architect")
        );
        assert_eq!(
            resolved.b.as_ref().map(|p| p.persona_id.as_str()),
            Some("perf-hawk")
        );

        assert_inline_triad_persona_resolves(dir.path())?;

        let deleted = delete_persona(dir.path(), "perf-hawk").map_err(|err| format!("{err:?}"))?;
        assert!(deleted.deleted);
        assert_eq!(
            delete_persona(dir.path(), "perf-hawk").err(),
            Some(PersonaRegistryError::NotFound)
        );
        Ok(())
    }

    fn assert_inline_triad_persona_resolves(dir: &Path) -> TestResult {
        upsert_persona(
            dir,
            &UpsertDiscussionPersonaRequest {
                file_name: Some("custom-triad-pack.toml".to_owned()),
                toml_content: r#"
schema_version = 1
id = "custom-triad-pack"
display_name = "맞춤 3인 세트"
description = "한 파일에 A·중재·B 프롬프트를 직접 정의한 세트"
role_scope = "triad"

[seats]
a = "당신은 참가자 A로서 단순성과 명확성을 최우선으로 제안한다."
moderator = "당신은 중재자로서 핵심 쟁점과 결론을 도출한다."
b = "당신은 참가자 B로서 실패 모드와 보안 경계를 감사한다."
"#
                .to_owned(),
                overwrite: false,
            },
        )
        .map_err(|err| format!("{err:?}"))?;
        let inline_resolved = resolve_requested_personas(
            dir,
            Some(&DiscussionRequestedPersonasWire {
                triad_persona_id: Some("custom-triad-pack".to_owned()),
                ..DiscussionRequestedPersonasWire::default()
            }),
        )
        .map_err(|err| format!("{err:?}"))?;
        assert_eq!(
            inline_resolved.a.as_ref().map(|p| p.persona_id.as_str()),
            Some("custom-triad-pack:a")
        );
        assert!(
            inline_resolved
                .moderator
                .as_ref()
                .is_some_and(|p| p.instructions.contains("중재자"))
        );
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn rejects_symlinked_persona_file_and_directory() -> TestResult {
        let dir = TempDir::create("personas-symlink")?;
        let target = dir.path().join("outside.toml");
        fs::write(
            &target,
            r#"
schema_version = 1
id = "symlinked"
display_name = "Symlink"
description = "Desc"
role_scope = "any"
instructions = "Should never load"
"#,
        )?;
        let personas_dir = dir.path().join("personas");
        fs::create_dir_all(&personas_dir)?;
        std::os::unix::fs::symlink(&target, personas_dir.join("symlinked.toml"))?;

        assert!(matches!(
            delete_persona(dir.path(), "symlinked"),
            Err(PersonaRegistryError::InvalidInput(_))
        ));
        // Symlinked file must also not appear in catalog.
        let items = list_personas(dir.path()).map_err(|err| format!("{err:?}"))?;
        assert!(items.iter().all(|item| item.persona_id != "symlinked"));
        Ok(())
    }

    #[test]
    fn triad_pack_upserts_roundtrips_and_rejects_extra_debaters() -> TestResult {
        let dir = TempDir::create("personas-pack-triad")?;
        let pack_toml = r#"
schema_version = 1
id = "pack-triad-business-test"
display_name = "3인 창업 검증 팩"
description = "3좌석(중재자+A+B) 전용 토론 팩"
role_scope = "pack"
categories = ["창업·비즈니스"]
instructions = "각 좌석의 전문 관점을 적용한다."

[seats]
a = "startup-strategist"
moderator = "business-neutral-moderator"
b = "customer-validator"
"#;
        let created = upsert_persona(
            dir.path(),
            &UpsertDiscussionPersonaRequest {
                file_name: Some("pack-triad-business-test.toml".to_owned()),
                toml_content: pack_toml.to_owned(),
                overwrite: false,
            },
        )
        .map_err(|err| format!("{err:?}"))?;
        assert_eq!(created.role_scope, DiscussionPersonaRoleScope::Pack);
        let created_json = serde_json::to_value(&created)?;
        assert!(created_json["seats"].get("extraDebaters").is_none());

        let listed = list_personas(dir.path()).map_err(|err| format!("{err:?}"))?;
        let reloaded = listed
            .iter()
            .find(|item| item.persona_id == "pack-triad-business-test")
            .ok_or("missing persisted triad pack")?;
        assert!(
            reloaded
                .seats
                .as_ref()
                .is_some_and(|s| s.extra_debaters.is_empty())
        );

        // Pack role_scope resolves cleanly via triadPersonaId.
        let resolved = resolve_requested_personas(
            dir.path(),
            Some(&DiscussionRequestedPersonasWire {
                triad_persona_id: Some("pack-triad-business-test".to_owned()),
                ..DiscussionRequestedPersonasWire::default()
            }),
        )
        .map_err(|err| format!("{err:?}"))?;
        assert_eq!(
            resolved.a.as_ref().map(|p| p.persona_id.as_str()),
            Some("startup-strategist")
        );

        assert_extra_debaters_rejected_fail_closed(dir.path());
        Ok(())
    }

    fn assert_extra_debaters_rejected_fail_closed(dir: &Path) {
        for bad_extra in [
            r#"["business-finance-analyst"]"#,
            r#"["business-finance-analyst","sales-growth-strategist","product-ops-architect","competitive-strategy-analyst"]"#,
            r#"[""]"#,
        ] {
            let bad_toml = format!(
                "schema_version = 1\nid = \"bad-pack\"\ndisplay_name = \"Bad\"\ndescription = \"Bad\"\nrole_scope = \"pack\"\n[seats]\na = \"startup-strategist\"\nmoderator = \"business-neutral-moderator\"\nb = \"customer-validator\"\nextra_debaters = {bad_extra}\n"
            );
            assert!(
                upsert_persona(
                    dir,
                    &UpsertDiscussionPersonaRequest {
                        file_name: None,
                        toml_content: bad_toml,
                        overwrite: false,
                    },
                )
                .is_err(),
                "expected fail-closed rejection for extra_debaters = {bad_extra}"
            );
        }
    }

    #[test]
    fn persona_default_model_and_profile_binding_roundtrips_and_fails_closed() -> TestResult {
        let dir = TempDir::create("personas-default-bindings")?;
        let profile_toml = r#"
schema_version = 1
id = "profile-bound-debater"
display_name = "프로파일 연결 토론자"
description = "특정 AgentProfile을 기본 모델로 지정합니다."
role_scope = "debater"
default_profile = "arch-reviewer-v1"
instructions = "프로파일 기준 모델로 아키텍처를 검토한다."
"#;
        let created_profile = upsert_persona(
            dir.path(),
            &UpsertDiscussionPersonaRequest {
                file_name: Some("profile-bound-debater.toml".to_owned()),
                toml_content: profile_toml.to_owned(),
                overwrite: false,
            },
        )
        .map_err(|err| format!("{err:?}"))?;
        let profile_json = serde_json::to_value(&created_profile)?;
        assert_eq!(profile_json["defaultProfile"], "arch-reviewer-v1");
        assert!(profile_json.get("defaultModel").is_none());
        assert!(profile_json.get("defaultProvider").is_none());
        assert!(profile_json.get("defaultEffect").is_none());

        let direct_toml = r#"
schema_version = 1
id = "direct-model-debater"
display_name = "직접 모델 토론자"
description = "Claude Code Opus 5.5를 기본 모델로 지정합니다."
role_scope = "debater"
default_provider = "claude"
default_model = "claude-opus-5-5"
default_effect = "high"
instructions = "직접 지정된 모델로 검증한다."
"#;
        let created_direct = upsert_persona(
            dir.path(),
            &UpsertDiscussionPersonaRequest {
                file_name: Some("direct-model-debater.toml".to_owned()),
                toml_content: direct_toml.to_owned(),
                overwrite: false,
            },
        )
        .map_err(|err| format!("{err:?}"))?;
        let direct_json = serde_json::to_value(&created_direct)?;
        assert!(direct_json.get("defaultProfile").is_none());
        assert_eq!(direct_json["defaultProvider"], "claude");
        assert_eq!(direct_json["defaultModel"], "claude-opus-5-5");
        assert_eq!(direct_json["defaultEffect"], "high");

        let listed = list_personas(dir.path()).map_err(|err| format!("{err:?}"))?;
        assert_eq!(
            listed
                .iter()
                .find(|p| p.persona_id == "profile-bound-debater")
                .and_then(|p| p.default_profile.as_deref()),
            Some("arch-reviewer-v1")
        );
        assert_eq!(
            listed
                .iter()
                .find(|p| p.persona_id == "direct-model-debater")
                .and_then(|p| p.default_model.as_deref()),
            Some("claude-opus-5-5")
        );

        assert_invalid_default_model_bindings_rejected(dir.path());
        Ok(())
    }

    fn assert_invalid_default_model_bindings_rejected(dir: &Path) {
        for bad_fields in [
            "default_profile = \"p1\"\ndefault_model = \"claude-opus-5-5\"",
            "default_effect = \"high\"",
            "default_provider = \"claude\"",
            "default_provider = \"openai\"\ndefault_model = \"gpt-6.1-sol\"",
            "default_model = \"gpt-5.6-sol\"",
            "default_model = \"gemini-3.8-flash\"",
            "default_provider = \"codex\"\ndefault_model = \"claude-opus-5-5\"",
            "default_provider = \"agy\"\ndefault_model = \"gpt-6.1-sol\"",
            "default_provider = \"claude\"\ndefault_model = \"agy/claude-opus-5-5\"",
            "default_model = \"claude-opus-5-5\"\ndefault_effect = \"turbo\"",
        ] {
            let toml = format!(
                "schema_version = 1\nid = \"bad-binding\"\ndisplay_name = \"Bad\"\ndescription = \"Bad\"\nrole_scope = \"debater\"\n{bad_fields}\ninstructions = \"Reject me\"\n"
            );
            assert!(
                upsert_persona(
                    dir,
                    &UpsertDiscussionPersonaRequest {
                        file_name: None,
                        toml_content: toml,
                        overwrite: false,
                    },
                )
                .is_err(),
                "expected rejection for binding fields:\n{bad_fields}"
            );
        }
    }

    const FULL_PRESET_PACK_TOML: &str = r#"
schema_version = 1
id = "pack-full-preset-triad"
display_name = "3인 풀셋 창업 위원회"
description = "3좌석별 모델·프로파일·조수·스킬과 기본 진행 규약을 모두 저장한 팩"
role_scope = "pack"
categories = ["창업·비즈니스"]
instructions = "모든 좌석이 저장된 모델과 스킬로 토론을 수행한다."

[seats]
a = "startup-strategist"
moderator = "business-neutral-moderator"
b = "customer-validator"

[pack_defaults]
moderator_prompt_id = "neutral-business-moderator"
max_rounds = 4
enable_web_search = true

[[seat_configs]]
seat = "moderator"
persona_id = "business-neutral-moderator"
provider = "claude"
model_id = "claude-opus-5-5"
effect = "high"
attached_skills = ["discussion-neutral-moderator"]
assistant_count = 0

[[seat_configs]]
seat = "a"
persona_id = "startup-strategist"
profile_id = "founder-profile-v1"
attached_skills = ["analyze", "plan"]
assistant_count = 2
assistant_provider = "claude"
assistant_model_id = "claude-haiku-5-5"
assistant_effect = "medium"
assistant_skills = ["deepsearch"]

[[seat_configs]]
seat = "b"
persona_id = "customer-validator"
provider = "codex"
model_id = "gpt-6.1-sol"
effect = "xhigh"
assistant_count = 1
assistant_model_id = "gpt-6.1-terra"
"#;

    #[test]
    fn pack_defaults_and_seat_configs_roundtrip_and_fail_closed() -> TestResult {
        let dir = TempDir::create("personas-pack-full-preset")?;
        let created = upsert_persona(
            dir.path(),
            &UpsertDiscussionPersonaRequest {
                file_name: Some("pack-full-preset-triad.toml".to_owned()),
                toml_content: FULL_PRESET_PACK_TOML.to_owned(),
                overwrite: false,
            },
        )
        .map_err(|err| format!("{err:?}"))?;
        let created_json = serde_json::to_value(&created)?;
        assert_eq!(
            created_json["packDefaults"]["moderatorPromptId"],
            "neutral-business-moderator"
        );
        assert_eq!(created_json["packDefaults"]["maxRounds"], 4);
        assert_eq!(created_json["packDefaults"]["enableWebSearch"], true);
        assert_eq!(created.seat_configs.len(), 3);
        assert_eq!(
            created_json["seatConfigs"][1]["profileId"],
            "founder-profile-v1"
        );
        assert_eq!(
            created_json["seatConfigs"][1]["assistantModelId"],
            "claude-haiku-5-5"
        );
        assert_eq!(
            created_json["seatConfigs"][1]["assistantSkills"],
            serde_json::json!(["deepsearch"])
        );

        let listed = list_personas(dir.path()).map_err(|err| format!("{err:?}"))?;
        let reloaded = listed
            .iter()
            .find(|item| item.persona_id == "pack-full-preset-triad")
            .ok_or("missing persisted full preset pack")?;
        assert_eq!(reloaded.pack_defaults, created.pack_defaults);
        assert_eq!(reloaded.seat_configs, created.seat_configs);
        // Legacy built-in packs omit packDefaults and seatConfigs on wire.
        let builtin = listed
            .iter()
            .find(|item| item.persona_id == "triad-adversarial-audit")
            .ok_or("missing builtin triad")?;
        let builtin_json = serde_json::to_value(builtin)?;
        assert!(builtin_json.get("packDefaults").is_none());
        assert!(builtin_json.get("seatConfigs").is_none());

        assert_custom_pack_overwrite_contract(dir.path())?;
        assert_invalid_pack_configs_rejected(dir.path());
        Ok(())
    }

    fn assert_custom_pack_overwrite_contract(dir: &Path) -> TestResult {
        let updated_toml = FULL_PRESET_PACK_TOML
            .replace("3인 풀셋 창업 위원회", "3인 풀셋 창업 위원회 (개정판)")
            .replace("max_rounds = 4", "max_rounds = 5")
            .replace("enable_web_search = true", "enable_web_search = false");
        // Default overwrite = false remains fail-closed on duplicate custom ID.
        assert_eq!(
            upsert_persona(
                dir,
                &UpsertDiscussionPersonaRequest {
                    file_name: Some("pack-full-preset-triad.toml".to_owned()),
                    toml_content: updated_toml.clone(),
                    overwrite: false,
                },
            )
            .err(),
            Some(PersonaRegistryError::InvalidInput(
                "Persona ID already exists; existing personas cannot be overwritten."
            ))
        );
        // Explicit overwrite = true atomically updates existing custom pack in place.
        let updated = upsert_persona(
            dir,
            &UpsertDiscussionPersonaRequest {
                file_name: Some("pack-full-preset-triad.toml".to_owned()),
                toml_content: updated_toml,
                overwrite: true,
            },
        )
        .map_err(|err| format!("{err:?}"))?;
        assert_eq!(updated.display_name, "3인 풀셋 창업 위원회 (개정판)");
        assert_eq!(
            updated.pack_defaults.as_ref().and_then(|d| d.max_rounds),
            Some(5)
        );
        assert_eq!(
            updated
                .pack_defaults
                .as_ref()
                .and_then(|d| d.enable_web_search),
            Some(false)
        );
        let listed = list_personas(dir).map_err(|err| format!("{err:?}"))?;
        let persisted = listed
            .iter()
            .find(|item| item.persona_id == "pack-full-preset-triad")
            .ok_or("missing overwritten pack")?;
        assert_eq!(persisted.display_name, "3인 풀셋 창업 위원회 (개정판)");
        assert_eq!(
            persisted.pack_defaults.as_ref().and_then(|d| d.max_rounds),
            Some(5)
        );
        Ok(())
    }

    fn assert_invalid_pack_configs_rejected(dir: &Path) {
        let pack_header = "schema_version = 1\nid = \"bad-pack-cfg\"\ndisplay_name = \"Bad\"\ndescription = \"Bad\"\nrole_scope = \"pack\"\n[seats]\na = \"startup-strategist\"\nmoderator = \"business-neutral-moderator\"\nb = \"customer-validator\"\n";
        let cases = [
            // Non-pack persona cannot define [pack_defaults] or [[seat_configs]].
            "schema_version = 1\nid = \"bad-nonpack-defaults\"\ndisplay_name = \"Bad\"\ndescription = \"Bad\"\nrole_scope = \"debater\"\ninstructions = \"hi\"\n[pack_defaults]\nmax_rounds = 3\n".to_owned(),
            "schema_version = 1\nid = \"bad-nonpack-seats\"\ndisplay_name = \"Bad\"\ndescription = \"Bad\"\nrole_scope = \"debater\"\ninstructions = \"hi\"\n[[seat_configs]]\nseat = \"a\"\n".to_owned(),
            // max_rounds out of 2..=6.
            format!("{pack_header}[pack_defaults]\nmax_rounds = 1\n"),
            format!("{pack_header}[pack_defaults]\nmax_rounds = 7\n"),
            // Moderator with assistant_count > 0 or assistant_skills.
            format!("{pack_header}[[seat_configs]]\nseat = \"moderator\"\nassistant_count = 1\n"),
            format!("{pack_header}[[seat_configs]]\nseat = \"moderator\"\nassistant_count = 0\nassistant_skills = [\"deepsearch\"]\n"),
            // Disallowed assistant model & assistant_count > 3.
            format!("{pack_header}[[seat_configs]]\nseat = \"a\"\nassistant_provider = \"claude\"\nassistant_model_id = \"claude-opus-5-5\"\n"),
            format!("{pack_header}[[seat_configs]]\nseat = \"a\"\nassistant_model_id = \"gpt-6.1-sol\"\n"),
            format!("{pack_header}[[seat_configs]]\nseat = \"a\"\nassistant_provider = \"claude\"\n"),
            format!("{pack_header}[[seat_configs]]\nseat = \"a\"\nassistant_count = 4\n"),
            // profile_id + model_id conflict in seat_configs.
            format!("{pack_header}[[seat_configs]]\nseat = \"a\"\nprofile_id = \"p1\"\nmodel_id = \"gpt-6.1-sol\"\n"),
            // Duplicate seat key.
            format!("{pack_header}[[seat_configs]]\nseat = \"a\"\nmodel_id = \"gpt-6.1-sol\"\n[[seat_configs]]\nseat = \"a\"\nmodel_id = \"claude-opus-5-5\"\n"),
            // Any extra_* seat in [[seat_configs]] must be rejected fail-closed.
            format!("{pack_header}[[seat_configs]]\nseat = \"extra_0\"\n"),
            format!("{pack_header}[[seat_configs]]\nseat = \"extra_1\"\n"),
            format!("{pack_header}[[seat_configs]]\nseat = \"extra_6\"\n"),
            format!("{pack_header}[[seat_configs]]\nseat = \"a\"\npersona_id = \"customer-validator\"\n"),
        ];
        for (idx, bad_toml) in cases.into_iter().enumerate() {
            assert!(
                upsert_persona(
                    dir,
                    &UpsertDiscussionPersonaRequest {
                        file_name: None,
                        toml_content: bad_toml,
                        overwrite: false,
                    },
                )
                .is_err(),
                "expected rejection for invalid pack config case #{idx}"
            );
        }
    }

    fn build_dynamic_nova_catalog() -> TestResult<ModelCatalog> {
        use heterarchy_orchestration_runtime::dag_run_autonomous::model_catalog::{
            BUNDLED_MODEL_CATALOG_TOML, parse_and_validate_model_catalog,
        };
        let mut fixture_toml = BUNDLED_MODEL_CATALOG_TOML.replace(
            "  \"claude-haiku-5-5\",\n]",
            "  \"claude-haiku-5-5\",\n  \"nova-7-xenon\",\n]",
        );
        fixture_toml.push_str(
            r#"

[effects.deep]
title = "Deep"
runner_effort = "xhigh"

[[models]]
id = "nova-7-xenon"
provider = "agy"
display_name = "Nova 7 Xenon"
supports_fast_mode = false
strength_label = "차세대 심층 감사"
effects = ["high", "deep"]
default_effect = "deep"

[models.role_affinity]
coordinator = 92
leader_candidate = 94
worker = 88
verifier = 100

[models.recommended_effects]
coordinator = "high"
leader_candidate = "deep"
worker = "high"
verifier = "deep"
"#,
        );
        Ok(parse_and_validate_model_catalog(&fixture_toml)?)
    }

    #[test]
    fn persona_validation_accepts_dynamic_catalog_model_and_custom_effect_and_rejects_unknown()
    -> TestResult {
        let custom_catalog = build_dynamic_nova_catalog()?;
        let dir = TempDir::create("personas-dynamic-catalog")?;

        let custom_persona = r#"
schema_version = 1
id = "nova-deep-auditor"
display_name = "Nova Deep Auditor"
description = "Uses a brand-new non-prefix AGY model and custom deep effect."
role_scope = "debater"
default_provider = "agy"
default_model = "nova-7-xenon"
default_effect = "deep"
instructions = "Audit contracts thoroughly."
"#;
        let saved = upsert_persona_in(
            &custom_catalog,
            dir.path(),
            &UpsertDiscussionPersonaRequest {
                file_name: Some("nova-deep-auditor.toml".to_owned()),
                toml_content: custom_persona.to_owned(),
                overwrite: false,
            },
        )
        .map_err(|err| format!("{err:?}"))?;
        assert_eq!(saved.default_provider.as_deref(), Some("agy"));
        assert_eq!(saved.default_model.as_deref(), Some("nova-7-xenon"));
        assert_eq!(saved.default_effect.as_deref(), Some("deep"));

        let reloaded =
            load_catalog_in(&custom_catalog, dir.path()).map_err(|err| format!("{err:?}"))?;
        assert!(reloaded.contains_key("nova-deep-auditor"));

        let custom_pack = r#"
schema_version = 1
id = "pack-nova-deep"
display_name = "Nova Deep Pack"
description = "Pack with dynamic 17th model and custom effect."
role_scope = "pack"
instructions = "Use custom catalog entries."

[seats]
a = "startup-strategist"
moderator = "business-neutral-moderator"
b = "customer-validator"

[[seat_configs]]
seat = "a"
provider = "agy"
model_id = "nova-7-xenon"
effect = "deep"
assistant_count = 1
assistant_provider = "agy"
assistant_model_id = "nova-7-xenon"
assistant_effect = "deep"
"#;
        let saved_pack = upsert_persona_in(
            &custom_catalog,
            dir.path(),
            &UpsertDiscussionPersonaRequest {
                file_name: None,
                toml_content: custom_pack.to_owned(),
                overwrite: false,
            },
        )
        .map_err(|err| format!("{err:?}"))?;
        assert_eq!(saved_pack.seat_configs.len(), 1);
        assert_eq!(saved_pack.seat_configs[0].effect.as_deref(), Some("deep"));
        assert_eq!(
            saved_pack.seat_configs[0].assistant_effect.as_deref(),
            Some("deep")
        );

        for bad in [
            custom_persona.replace("default_effect = \"deep\"", "default_effect = \"ghost\""),
            custom_persona
                .replace("default_provider = \"agy\"", "default_provider = \"codex\"")
                .replace(
                    "default_model = \"nova-7-xenon\"",
                    "default_model = \"gpt-6.2-sol\"",
                ),
            custom_persona.replace("default_provider = \"agy\"", "default_provider = \"codex\""),
        ] {
            assert!(
                upsert_persona_in(
                    &custom_catalog,
                    dir.path(),
                    &UpsertDiscussionPersonaRequest {
                        file_name: None,
                        toml_content: bad,
                        overwrite: true,
                    },
                )
                .is_err()
            );
        }
        Ok(())
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn roundtable_pack_roundtrips_and_rejects_gapped_or_inactive_seats() -> TestResult {
        let dir = TempDir::create("personas-roundtable-pack")?;
        let six_seat_toml = r#"
schema_version = 1
id = "pack-roundtable-6-test"
display_name = "6인 다자 검증 팩"
description = "최대 6석(중재자+A~E) 및 round1_mode 기본값 라운드트립 테스트"
role_scope = "pack"
categories = ["범용·중재"]

[pack_defaults]
max_rounds = 4
enable_web_search = true
round1_mode = "sequential"

[seats]
a = "startup-strategist"
moderator = "business-neutral-moderator"
b = "customer-validator"
c = "business-finance-analyst"
d = "sales-growth-strategist"
e = "product-ops-architect"

[[seat_configs]]
seat = "moderator"
persona_id = "business-neutral-moderator"
provider = "codex"
model_id = "gpt-6.2-astra"
effect = "high"

[[seat_configs]]
seat = "a"
persona_id = "startup-strategist"
provider = "codex"
model_id = "gpt-6.2-sol"
effect = "high"

[[seat_configs]]
seat = "b"
persona_id = "customer-validator"
provider = "agy"
model_id = "gemini-4-hydrogen"
effect = "high"

[[seat_configs]]
seat = "c"
persona_id = "business-finance-analyst"
provider = "claude"
model_id = "claude-opus-5-5"
effect = "high"
attached_skills = ["deepsearch"]
assistant_count = 1
assistant_provider = "claude"
assistant_model_id = "claude-haiku-5-5"
assistant_effect = "medium"

[[seat_configs]]
seat = "d"
persona_id = "sales-growth-strategist"
provider = "codex"
model_id = "gpt-6.2-sol"
effect = "medium"

[[seat_configs]]
seat = "e"
persona_id = "product-ops-architect"
provider = "agy"
model_id = "gemini-4-hydrogen"
effect = "medium"
"#;
        let created = upsert_persona(
            dir.path(),
            &UpsertDiscussionPersonaRequest {
                file_name: Some("pack-roundtable-6-test.toml".to_owned()),
                toml_content: six_seat_toml.to_owned(),
                overwrite: false,
            },
        )
        .map_err(|err| format!("{err:?}"))?;
        let created_json = serde_json::to_value(&created)?;
        assert_eq!(created_json["packDefaults"]["round1Mode"], "sequential");
        assert_eq!(created_json["seats"]["c"], "business-finance-analyst");
        assert_eq!(created_json["seats"]["d"], "sales-growth-strategist");
        assert_eq!(created_json["seats"]["e"], "product-ops-architect");
        assert_eq!(created.seat_configs.len(), 6);

        let resolved = resolve_requested_personas(
            dir.path(),
            Some(&DiscussionRequestedPersonasWire {
                triad_persona_id: Some("pack-roundtable-6-test".to_owned()),
                ..DiscussionRequestedPersonasWire::default()
            }),
        )
        .map_err(|err| format!("{err:?}"))?;
        assert_eq!(
            resolved.c.as_ref().map(|p| p.persona_id.as_str()),
            Some("business-finance-analyst")
        );
        assert_eq!(
            resolved.d.as_ref().map(|p| p.persona_id.as_str()),
            Some("sales-growth-strategist")
        );
        assert_eq!(
            resolved.e.as_ref().map(|p| p.persona_id.as_str()),
            Some("product-ops-architect")
        );

        let builtin_rt = resolve_requested_personas(
            dir.path(),
            Some(&DiscussionRequestedPersonasWire {
                triad_persona_id: Some("roundtable-4-perspectives".to_owned()),
                ..DiscussionRequestedPersonasWire::default()
            }),
        )
        .map_err(|err| format!("{err:?}"))?;
        assert_eq!(
            builtin_rt.c.as_ref().map(|p| p.persona_id.as_str()),
            Some("roundtable-4-perspectives:c")
        );
        assert!(builtin_rt.d.is_none());

        for bad_toml in [
            // Gapped seat: d without c.
            "schema_version = 1\nid = \"bad-gap-d\"\ndisplay_name = \"Bad\"\ndescription = \"Bad\"\nrole_scope = \"pack\"\n[seats]\na = \"startup-strategist\"\nmoderator = \"business-neutral-moderator\"\nb = \"customer-validator\"\nd = \"sales-growth-strategist\"\n",
            // Gapped seat: e without d.
            "schema_version = 1\nid = \"bad-gap-e\"\ndisplay_name = \"Bad\"\ndescription = \"Bad\"\nrole_scope = \"pack\"\n[seats]\na = \"startup-strategist\"\nmoderator = \"business-neutral-moderator\"\nb = \"customer-validator\"\nc = \"business-finance-analyst\"\ne = \"product-ops-architect\"\n",
            // seat_configs referencing c when [seats] has only 3 seats.
            "schema_version = 1\nid = \"bad-cfg-c\"\ndisplay_name = \"Bad\"\ndescription = \"Bad\"\nrole_scope = \"pack\"\n[seats]\na = \"startup-strategist\"\nmoderator = \"business-neutral-moderator\"\nb = \"customer-validator\"\n[[seat_configs]]\nseat = \"c\"\nmodel_id = \"gpt-6.2-sol\"\n",
            // Duplicate debater persona between a and c.
            "schema_version = 1\nid = \"bad-dup-c\"\ndisplay_name = \"Bad\"\ndescription = \"Bad\"\nrole_scope = \"pack\"\n[seats]\na = \"startup-strategist\"\nmoderator = \"business-neutral-moderator\"\nb = \"customer-validator\"\nc = \"startup-strategist\"\n",
        ] {
            assert!(
                upsert_persona(
                    dir.path(),
                    &UpsertDiscussionPersonaRequest {
                        file_name: None,
                        toml_content: bad_toml.to_owned(),
                        overwrite: false,
                    },
                )
                .is_err(),
                "expected fail-closed rejection for:\n{bad_toml}"
            );
        }
        Ok(())
    }
}
