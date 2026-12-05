//! Dedicated non-Tokio PostgreSQL client worker for Sessions catalogs.
//!
//! `postgres::Client` manages its own internal Tokio runtime and panics if
//! created or driven directly on a Tokio worker thread. Hosting the connection
//! on a dedicated OS thread lets synchronous catalog methods run safely from
//! both plain threads and Tokio tasks without leaking connection lifetimes.

use std::fmt;
use std::sync::{Mutex, mpsc};
use std::thread::{self, JoinHandle};

use forge_domain::TimestampMillis;
use postgres::{Client, Config, NoTls, error::SqlState};
use thiserror::Error;

const WORKER_QUEUE_CAPACITY: usize = 16;

type PgJob = Box<dyn FnOnce(&mut Client) + Send + 'static>;

enum ClockStep<T, E> {
    NeedClock(mpsc::SyncSender<Result<TimestampMillis, E>>),
    Done(Result<T, E>),
}

/// Low-level PostgreSQL worker transport failure.
#[derive(Debug, Error)]
pub(crate) enum PgWorkerError {
    #[error("PostgreSQL URL is invalid")]
    InvalidDatabaseUrl,
    #[error("failed to spawn PostgreSQL worker thread: {0}")]
    Spawn(String),
    #[error("PostgreSQL connect error: {0}")]
    Connect(String),
    #[error("PostgreSQL worker channel closed unexpectedly")]
    Disconnected,
}

/// Validate and parse a PostgreSQL connection URL without echoing credentials.
///
/// # Errors
/// Rejects blank strings, URLs without a `postgres://` or `postgresql://`
/// scheme, or strings rejected by `postgres::Config`.
pub fn parse_postgres_url(url: &str) -> Result<Config, PgUrlError> {
    let trimmed = url.trim();
    if trimmed.is_empty()
        || (!trimmed.starts_with("postgres://") && !trimmed.starts_with("postgresql://"))
    {
        return Err(PgUrlError);
    }
    trimmed.parse::<Config>().map_err(|_| PgUrlError)
}

/// Invalid PostgreSQL connection URL (redacted so credentials are never logged).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("invalid PostgreSQL database URL")]
pub struct PgUrlError;

/// Dedicated synchronous PostgreSQL connection owner.
pub(crate) struct PgWorker {
    sender: Mutex<Option<mpsc::SyncSender<PgJob>>>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl fmt::Debug for PgWorker {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("PgWorker").finish_non_exhaustive()
    }
}

impl PgWorker {
    pub(crate) fn connect(database_url: &str, thread_name: &str) -> Result<Self, PgWorkerError> {
        let config =
            parse_postgres_url(database_url).map_err(|_| PgWorkerError::InvalidDatabaseUrl)?;
        let (job_tx, job_rx) = mpsc::sync_channel::<PgJob>(WORKER_QUEUE_CAPACITY);
        let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<(), String>>(1);

        let handle = thread::Builder::new()
            .name(thread_name.to_owned())
            .spawn(move || {
                let mut client = match config.connect(NoTls) {
                    Ok(client) => {
                        let _ = ready_tx.send(Ok(()));
                        client
                    }
                    Err(error) => {
                        let _ = ready_tx.send(Err(redact_pg_error("connect", &error)));
                        return;
                    }
                };
                while let Ok(job) = job_rx.recv() {
                    job(&mut client);
                }
            })
            .map_err(|error| PgWorkerError::Spawn(error.kind().to_string()))?;

        match ready_rx.recv() {
            Ok(Ok(())) => Ok(Self {
                sender: Mutex::new(Some(job_tx)),
                thread: Mutex::new(Some(handle)),
            }),
            Ok(Err(detail)) => {
                let _ = handle.join();
                Err(PgWorkerError::Connect(detail))
            }
            Err(_) => {
                let _ = handle.join();
                Err(PgWorkerError::Disconnected)
            }
        }
    }

    pub(crate) fn exec<T, E, F>(&self, job: F) -> Result<T, E>
    where
        T: Send + 'static,
        E: From<PgWorkerError> + Send + 'static,
        F: FnOnce(&mut Client) -> Result<T, E> + Send + 'static,
    {
        let (reply_tx, reply_rx) = mpsc::sync_channel::<Result<T, E>>(1);
        let boxed: PgJob = Box::new(move |client| {
            let outcome = job(client);
            let _ = reply_tx.send(outcome);
        });
        let guard = self
            .sender
            .lock()
            .map_err(|_| E::from(PgWorkerError::Disconnected))?;
        let Some(sender) = guard.as_ref() else {
            return Err(E::from(PgWorkerError::Disconnected));
        };
        sender
            .send(boxed)
            .map_err(|_| E::from(PgWorkerError::Disconnected))?;
        drop(guard);
        reply_rx
            .recv()
            .map_err(|_| E::from(PgWorkerError::Disconnected))?
    }

    pub(crate) fn exec_with_clock<T, E, C, F>(&self, sample_clock: C, job: F) -> Result<T, E>
    where
        T: Send + 'static,
        E: From<PgWorkerError> + Send + 'static,
        C: FnOnce() -> Result<TimestampMillis, E>,
        F: FnOnce(&mut Client, &mut dyn FnMut() -> Result<TimestampMillis, E>) -> Result<T, E>
            + Send
            + 'static,
    {
        let (step_tx, step_rx) = mpsc::sync_channel::<ClockStep<T, E>>(1);
        let boxed: PgJob = Box::new(move |client| {
            let step_tx_for_clock = step_tx.clone();
            let mut clock_cb = move || -> Result<TimestampMillis, E> {
                let (clock_tx, clock_rx) = mpsc::sync_channel::<Result<TimestampMillis, E>>(1);
                step_tx_for_clock
                    .send(ClockStep::NeedClock(clock_tx))
                    .map_err(|_| E::from(PgWorkerError::Disconnected))?;
                clock_rx
                    .recv()
                    .map_err(|_| E::from(PgWorkerError::Disconnected))?
            };
            let outcome = job(client, &mut clock_cb);
            let _ = step_tx.send(ClockStep::Done(outcome));
        });
        let guard = self
            .sender
            .lock()
            .map_err(|_| E::from(PgWorkerError::Disconnected))?;
        let Some(sender) = guard.as_ref() else {
            return Err(E::from(PgWorkerError::Disconnected));
        };
        sender
            .send(boxed)
            .map_err(|_| E::from(PgWorkerError::Disconnected))?;
        drop(guard);

        let mut sample_clock = Some(sample_clock);
        loop {
            match step_rx
                .recv()
                .map_err(|_| E::from(PgWorkerError::Disconnected))?
            {
                ClockStep::NeedClock(reply_tx) => {
                    let result = match sample_clock.take() {
                        Some(sampler) => sampler(),
                        None => Err(E::from(PgWorkerError::Disconnected)),
                    };
                    let _ = reply_tx.send(result);
                }
                ClockStep::Done(result) => return result,
            }
        }
    }
}

impl Drop for PgWorker {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.sender.lock() {
            let _ = guard.take();
        }
        if let Ok(mut guard) = self.thread.lock()
            && let Some(handle) = guard.take()
        {
            let _ = handle.join();
        }
    }
}

pub(crate) fn is_unique_violation(error: &postgres::Error) -> bool {
    error.code() == Some(&SqlState::UNIQUE_VIOLATION)
}

/// Redact raw `postgres::Error` details so server banners, SQL snippets,
/// connection parameters, or constraint payloads never leak into logs or
/// higher-layer diagnostics. Preserves only the operation label and SQLSTATE.
pub(crate) fn redact_pg_error(operation: &'static str, error: &postgres::Error) -> String {
    match error.code() {
        Some(sqlstate) => format!("{operation} failed (SQLSTATE {})", sqlstate.code()),
        None => format!("{operation} failed"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connect_and_url_errors_redact_credentials_and_raw_driver_details()
    -> Result<(), Box<dyn std::error::Error>> {
        let secret_url = "not-a-pg-url://user:SUPER_SECRET_PW@127.0.0.1:5432/db";
        let Err(err) = PgWorker::connect(secret_url, "pg-worker-redact-test") else {
            return Err("invalid scheme must fail".into());
        };
        assert!(matches!(err, PgWorkerError::InvalidDatabaseUrl));
        assert!(!err.to_string().contains("SUPER_SECRET_PW"));

        // Unreachable loopback port 1 must fail with redacted connect error (no secret/host leak).
        let unreachable_url = "postgres://user:SUPER_SECRET_PW@127.0.0.1:1/db?connect_timeout=1";
        let Err(connect_err) = PgWorker::connect(unreachable_url, "pg-worker-redact-connect-test")
        else {
            return Err("unreachable port must fail".into());
        };
        let rendered = connect_err.to_string();
        assert!(matches!(connect_err, PgWorkerError::Connect(_)));
        assert!(rendered.contains("connect failed"), "got: {rendered}");
        assert!(!rendered.contains("SUPER_SECRET_PW"), "got: {rendered}");
        assert!(!rendered.contains("127.0.0.1"), "got: {rendered}");
        Ok(())
    }
}
