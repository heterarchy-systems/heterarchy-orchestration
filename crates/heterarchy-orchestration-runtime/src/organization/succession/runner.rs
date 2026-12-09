//! One governance turn's runner call, with nothing held: no catalog lock,
//! no transaction. Its outcome is the raw final reply, which only the store
//! parses; a failure the store records as FAILED (an attempt), including a
//! connection that broke after the request was sent; or a run that never
//! started, which releases the turn without using an attempt.

use std::net::SocketAddr;
use std::time::Duration;

use crate::execution_supervisor::{
    CliRunExecutionStatus, CliRunRequest, CliRunResponse, RunnerClientError, RunnerHttpClient,
};

/// What a runner call produced for one turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TurnRunResult {
    /// The CLI completed; its final reply, unparsed.
    Reply(String),
    /// The run started and produced no usable reply: it failed, timed out
    /// or printed nothing. The code is 1..=48 of `A-Z` and `_`.
    Failed(String),
    /// Nothing ran: the runner reported the CLI busy, could not be reached
    /// or is not configured. Same code form.
    NotStarted(String),
}

impl TurnRunResult {
    /// Whether the run may still be going on the runner: the connection
    /// broke after the request was sent, or the call timed out. Its run id
    /// then gets a best-effort cancel before the turn is re-claimed.
    #[must_use]
    pub fn may_still_run(&self) -> bool {
        matches!(self, Self::Failed(code) if code == RUNNER_DISCONNECTED || code == RUNNER_TIMEOUT)
    }
}

fn failed(code: &str) -> TurnRunResult {
    TurnRunResult::Failed(code.to_owned())
}

fn not_started(code: &str) -> TurnRunResult {
    TurnRunResult::NotStarted(code.to_owned())
}

/// The runner's code for a CLI that is busy with another run; nothing was
/// started.
const CLI_BUSY: &str = "CLI_BUSY";
/// The connection broke after the request was sent.
const RUNNER_DISCONNECTED: &str = "RUNNER_DISCONNECTED";
/// The runner call outlived the turn timeout.
const RUNNER_TIMEOUT: &str = "RUNNER_TIMEOUT";
/// The client bound of a cancel, and of a request that names no timeout:
/// the longest turn timeout.
const CANCEL_TIMEOUT_MS: u64 =
    heterarchy_orchestration_policy::organization_governance::succession::TURN_TIMEOUT_MS;

/// A runner error code, when it is one the store can record.
fn runner_code(code: Option<&str>) -> Option<&str> {
    code.filter(|code| {
        !code.is_empty()
            && code.len() <= 48
            && code
                .bytes()
                .all(|byte| byte.is_ascii_uppercase() || byte == b'_')
    })
}

/// Map one runner outcome onto the turn result. A completed run whose
/// reply is empty after trimming printed nothing: `CLI_OUTPUT_MISSING`.
/// `RunnerClientError::Unavailable` (connect or handshake failed) counts
/// as not started. `RunnerClientError::Disconnected` (the connection broke
/// after the request was sent) is a failed attempt, `RUNNER_DISCONNECTED`:
/// the run may have started, so the driver cancels it best-effort.
#[must_use]
pub fn turn_run_result(outcome: Result<CliRunResponse, RunnerClientError>) -> TurnRunResult {
    match outcome {
        Ok(response) => match response.execution_status {
            CliRunExecutionStatus::Completed => match response.reply {
                Some(reply) if !reply.trim().is_empty() => TurnRunResult::Reply(reply),
                _ => failed("CLI_OUTPUT_MISSING"),
            },
            CliRunExecutionStatus::Unavailable
                if response.error_code.as_deref() == Some(CLI_BUSY) =>
            {
                not_started(CLI_BUSY)
            }
            CliRunExecutionStatus::Unavailable => {
                failed(runner_code(response.error_code.as_deref()).unwrap_or("RUNNER_UNAVAILABLE"))
            }
            CliRunExecutionStatus::Failed => {
                failed(runner_code(response.error_code.as_deref()).unwrap_or("RUNNER_FAILED"))
            }
        },
        Err(RunnerClientError::Timeout) => failed(RUNNER_TIMEOUT),
        Err(RunnerClientError::Capacity) => not_started("RUNNER_BUSY"),
        Err(RunnerClientError::Unavailable) => not_started("RUNNER_UNREACHABLE"),
        Err(RunnerClientError::Disconnected) => failed(RUNNER_DISCONNECTED),
        Err(RunnerClientError::Configuration) => not_started("RUNNER_UNAVAILABLE"),
        Err(RunnerClientError::Rejected { code, .. }) => {
            failed(runner_code(code.as_deref()).unwrap_or("RUNNER_REJECTED"))
        }
        Err(RunnerClientError::Protocol | RunnerClientError::InvalidRequest) => {
            failed("RUNNER_FAILED")
        }
    }
}

/// The run id a governance turn's runner call carries.
#[must_use]
pub fn governance_run_id(run_id: uuid::Uuid) -> String {
    format!("org-gov-{}", run_id.simple())
}

/// A runner client whose call outlives a run by nothing: `timeout_ms` is
/// the turn kind's runner timeout.
fn client(runner_addr: Option<SocketAddr>, timeout_ms: u64) -> Option<RunnerHttpClient> {
    RunnerHttpClient::new(runner_addr?)
        .and_then(|client| client.with_run_timeout(Duration::from_millis(timeout_ms)))
        .ok()
}

/// Run one prepared turn on the runner at `runner_addr`, bounded by the
/// request's timeout.
pub async fn run_governance_turn(
    runner_addr: Option<SocketAddr>,
    request: &CliRunRequest,
) -> TurnRunResult {
    let timeout_ms = request.timeout_ms.unwrap_or(CANCEL_TIMEOUT_MS);
    let Some(client) = client(runner_addr, timeout_ms) else {
        return not_started("RUNNER_UNAVAILABLE");
    };
    turn_run_result(client.execute_run(request).await)
}

/// Best-effort cancel of a governance run that is no longer awaited.
pub async fn cancel_governance_run(runner_addr: Option<SocketAddr>, run_id: uuid::Uuid) {
    if let Some(client) = client(runner_addr, CANCEL_TIMEOUT_MS) {
        let _ = client.cancel_run(&governance_run_id(run_id)).await;
    }
}
