//! Dedicated non-Tokio PostgreSQL client worker for Sessions catalogs.
//!
//! `postgres::Client` manages its own internal Tokio runtime and panics if
//! created or driven directly on a Tokio worker thread. Hosting the connection
//! on a dedicated OS thread lets synchronous catalog methods run safely from
//! both plain threads and Tokio tasks without leaking connection lifetimes,
//! while deterministically reconnecting on the next command after a closed or
//! terminated connection without silent automatic retries.

use std::fmt;
use std::sync::{Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use postgres::{Client, Config, NoTls, error::SqlState};
use thiserror::Error;

const WORKER_QUEUE_CAPACITY: usize = 16;
const PG_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const PG_KEEPALIVES_IDLE: Duration = Duration::from_secs(30);
const PG_KEEPALIVES_INTERVAL: Duration = Duration::from_secs(10);
const PG_KEEPALIVES_RETRIES: u32 = 3;

type PgJob<E> = Box<dyn FnOnce(&mut WorkerSession<E>) + Send + 'static>;
type InitFn<E> = Box<dyn Fn(&mut Client) -> Result<bool, E> + Send + 'static>;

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

/// Catalog error classification allowing [`PgWorker`] to drop a poisoned
/// connection after shutdown/connection SQLSTATE failures without automatic retry.
pub(crate) trait PgCatalogError: From<PgWorkerError> + Send + 'static {
    fn is_connection_fatal(&self) -> bool;
}

impl PgCatalogError for PgWorkerError {
    fn is_connection_fatal(&self) -> bool {
        matches!(self, Self::Connect(_))
    }
}

pub(crate) fn detail_has_fatal_sqlstate(detail: &str) -> bool {
    ["(SQLSTATE 57P01)", "(SQLSTATE 57P02)", "(SQLSTATE 57P03)"]
        .iter()
        .any(|marker| detail.ends_with(marker))
        || detail.contains("(SQLSTATE 08")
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
    let mut config = trimmed.parse::<Config>().map_err(|_| PgUrlError)?;
    config
        .keepalives(true)
        .keepalives_idle(PG_KEEPALIVES_IDLE)
        .keepalives_interval(PG_KEEPALIVES_INTERVAL)
        .keepalives_retries(PG_KEEPALIVES_RETRIES);
    Ok(config)
}

/// Invalid PostgreSQL connection URL (redacted so credentials are never logged).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("invalid PostgreSQL database URL")]
pub struct PgUrlError;

struct WorkerSession<E> {
    config: Config,
    init: InitFn<E>,
    on_missing_after_open: fn() -> E,
    client: Option<Client>,
}

fn connect_and_initialize<E: PgCatalogError>(
    config: &Config,
    init: &dyn Fn(&mut Client) -> Result<bool, E>,
) -> Result<Option<Client>, E> {
    let mut client = config
        .connect(NoTls)
        .map_err(|error| E::from(PgWorkerError::Connect(redact_pg_error("connect", &error))))?;
    if init(&mut client)? {
        Ok(Some(client))
    } else {
        Ok(None)
    }
}

/// Dedicated synchronous PostgreSQL connection owner.
pub(crate) struct PgWorker<E = PgWorkerError> {
    sender: Mutex<Option<mpsc::SyncSender<PgJob<E>>>>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl<E> fmt::Debug for PgWorker<E> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("PgWorker").finish_non_exhaustive()
    }
}

impl<E: PgCatalogError> PgWorker<E> {
    pub(crate) fn connect<Init>(
        database_url: &str,
        thread_name: &str,
        init: Init,
    ) -> Result<Self, E>
    where
        Init: Fn(&mut Client) -> Result<(), E> + Send + 'static,
    {
        Self::connect_optional(
            database_url,
            thread_name,
            move |client| init(client).map(|()| true),
            || E::from(PgWorkerError::Disconnected),
        )?
        .ok_or_else(|| E::from(PgWorkerError::Disconnected))
    }

    pub(crate) fn connect_optional<Init>(
        database_url: &str,
        thread_name: &str,
        init: Init,
        on_missing_after_open: fn() -> E,
    ) -> Result<Option<Self>, E>
    where
        Init: Fn(&mut Client) -> Result<bool, E> + Send + 'static,
    {
        let mut config = parse_postgres_url(database_url)
            .map_err(|_| E::from(PgWorkerError::InvalidDatabaseUrl))?;
        config.connect_timeout(PG_CONNECT_TIMEOUT);

        let init: InitFn<E> = Box::new(init);
        let (job_tx, job_rx) = mpsc::sync_channel::<PgJob<E>>(WORKER_QUEUE_CAPACITY);
        let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<bool, E>>(1);

        let handle = thread::Builder::new()
            .name(thread_name.to_owned())
            .spawn(move || {
                let client = match connect_and_initialize(&config, &init) {
                    Ok(Some(client)) => {
                        if ready_tx.send(Ok(true)).is_err() {
                            return;
                        }
                        client
                    }
                    Ok(None) => {
                        let _ = ready_tx.send(Ok(false));
                        return;
                    }
                    Err(error) => {
                        let _ = ready_tx.send(Err(error));
                        return;
                    }
                };
                let mut session = WorkerSession {
                    config,
                    init,
                    on_missing_after_open,
                    client: Some(client),
                };
                while let Ok(job) = job_rx.recv() {
                    job(&mut session);
                }
            })
            .map_err(|error| E::from(PgWorkerError::Spawn(error.kind().to_string())))?;

        match ready_rx.recv() {
            Ok(Ok(true)) => Ok(Some(Self {
                sender: Mutex::new(Some(job_tx)),
                thread: Mutex::new(Some(handle)),
            })),
            Ok(Ok(false)) => {
                drop(job_tx);
                let _ = handle.join();
                Ok(None)
            }
            Ok(Err(error)) => {
                drop(job_tx);
                let _ = handle.join();
                Err(error)
            }
            Err(_) => {
                drop(job_tx);
                let _ = handle.join();
                Err(E::from(PgWorkerError::Disconnected))
            }
        }
    }

    pub(crate) fn exec<T, F>(&self, job: F) -> Result<T, E>
    where
        T: Send + 'static,
        F: FnOnce(&mut Client) -> Result<T, E> + Send + 'static,
    {
        let (reply_tx, reply_rx) = mpsc::sync_channel::<Result<T, E>>(1);
        let boxed: PgJob<E> = Box::new(move |session| {
            if session.client.as_ref().is_none_or(Client::is_closed) {
                session.client = None;
                match connect_and_initialize(&session.config, &session.init) {
                    Ok(Some(reconnected)) => {
                        session.client = Some(reconnected);
                    }
                    Ok(None) => {
                        let _ = reply_tx.send(Err((session.on_missing_after_open)()));
                        return;
                    }
                    Err(error) => {
                        let _ = reply_tx.send(Err(error));
                        return;
                    }
                }
            }
            let Some(ref mut active_client) = session.client else {
                let _ = reply_tx.send(Err(E::from(PgWorkerError::Disconnected)));
                return;
            };
            let outcome = job(active_client);
            let should_drop = active_client.is_closed()
                || outcome
                    .as_ref()
                    .err()
                    .is_some_and(PgCatalogError::is_connection_fatal);
            let _ = reply_tx.send(outcome);
            if should_drop {
                session.client = None;
            }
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
}

impl<E> Drop for PgWorker<E> {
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
        let Err(err) =
            PgWorker::<PgWorkerError>::connect(secret_url, "pg-worker-redact-test", |_| Ok(()))
        else {
            return Err("invalid scheme must fail".into());
        };
        assert!(matches!(err, PgWorkerError::InvalidDatabaseUrl));
        assert!(!err.to_string().contains("SUPER_SECRET_PW"));

        // Unreachable loopback port 1 must fail with redacted connect error (no secret/host leak).
        let unreachable_url = "postgres://user:SUPER_SECRET_PW@127.0.0.1:1/db?connect_timeout=1";
        let Err(connect_err) = PgWorker::<PgWorkerError>::connect(
            unreachable_url,
            "pg-worker-redact-connect-test",
            |_| Ok(()),
        ) else {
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
