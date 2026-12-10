//! Dedicated non-Tokio PostgreSQL client worker for Discussion persistence.
//!
//! `postgres::Client` manages its own internal Tokio runtime and panics if
//! created or driven directly on a Tokio worker thread. Hosting the connection
//! on a dedicated OS thread lets synchronous store methods run safely from
//! both plain threads and Tokio tasks without leaking connection lifetimes,
//! while reconnecting closed connections on the next top-level command boundary
//! (`!tx_active`) without silent retries, mid-transaction auto-commits, or
//! re-running store boot reconciliation.

use std::fmt;
use std::sync::{Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use heterarchy_orchestration_sessions::parse_postgres_url;
use postgres::{Client, Config, NoTls};
use thiserror::Error;

const WORKER_QUEUE_CAPACITY: usize = 16;
const PG_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

type PgJob = Box<dyn FnOnce(&mut PgWorkerState) + Send + 'static>;

/// Low-level PostgreSQL worker transport or transaction-boundary failure.
#[derive(Debug, Error)]
pub(crate) enum PgWorkerError {
    #[error("PostgreSQL URL is invalid")]
    InvalidDatabaseUrl,
    #[error("failed to spawn PostgreSQL worker thread: {0}")]
    Spawn(String),
    #[error("PostgreSQL connect error: {0}")]
    Connect(String),
    #[error("PostgreSQL transaction error: {0}")]
    Transaction(String),
    #[error("PostgreSQL worker channel closed unexpectedly")]
    Disconnected,
}

fn connect_and_configure(config: &Config) -> Result<Client, PgWorkerError> {
    config
        .connect(NoTls)
        .map_err(|error| PgWorkerError::Connect(redact_pg_error("connect", &error)))
}

/// Per-connection PostgreSQL client and transaction fence owned by the worker thread.
pub(crate) struct PgWorkerState {
    config: Config,
    tx_active: bool,
    client: Option<Client>,
}

impl PgWorkerState {
    fn new(config: Config, client: Client) -> Self {
        Self {
            config,
            tx_active: false,
            client: Some(client),
        }
    }

    fn drop_client(&mut self) {
        self.client = None;
    }

    fn sweep_closed_client(&mut self) {
        if self.client.as_ref().is_some_and(Client::is_closed) {
            self.drop_client();
        }
    }

    pub(crate) fn pg_err(&mut self, operation: &'static str, error: &postgres::Error) -> String {
        if is_connection_fatal_pg_error(error)
            || self.client.as_ref().is_some_and(Client::is_closed)
        {
            self.drop_client();
        }
        redact_pg_error(operation, error)
    }

    pub(crate) fn drop_if_fatal_detail(&mut self, detail: &str) {
        if self.client.as_ref().is_some_and(Client::is_closed) || detail_has_fatal_sqlstate(detail)
        {
            self.drop_client();
        }
    }

    pub(crate) fn ensure_client(&mut self) -> Result<&mut Client, PgWorkerError> {
        if self.tx_active {
            if self.client.as_ref().is_none_or(Client::is_closed) {
                self.drop_client();
                return Err(PgWorkerError::Transaction(
                    "transaction connection closed".to_owned(),
                ));
            }
            return self.client.as_mut().ok_or_else(|| {
                PgWorkerError::Transaction("transaction connection closed".to_owned())
            });
        }

        if self.client.as_ref().is_none_or(Client::is_closed) {
            self.drop_client();
            let reconnected = connect_and_configure(&self.config)?;
            self.client = Some(reconnected);
        }
        self.client.as_mut().ok_or(PgWorkerError::Disconnected)
    }

    /// Client for a job that may open its own transaction; refused inside a `PgTx`,
    /// where the job's own COMMIT would commit the outer transaction early.
    pub(crate) fn ensure_top_level_client(&mut self) -> Result<&mut Client, PgWorkerError> {
        if self.tx_active {
            return Err(PgWorkerError::Transaction(
                "transaction already active".to_owned(),
            ));
        }
        self.ensure_client()
    }

    pub(crate) fn begin_tx(
        &mut self,
        immediate_lock: Option<(&'static str, i32)>,
    ) -> Result<(), PgWorkerError> {
        if self.tx_active {
            return Err(PgWorkerError::Transaction(
                "transaction already active".to_owned(),
            ));
        }
        if let Err(error) = self.ensure_client()?.batch_execute("BEGIN") {
            return Err(PgWorkerError::Transaction(self.pg_err("begin", &error)));
        }
        self.tx_active = true;

        if let Some((lock_sql, lock_tag)) = immediate_lock {
            // Every lock-step failure, including a closed client, reaches the cleanup
            // below so `tx_active` never stays set without an owning `PgTx`.
            let lock_outcome = match self.ensure_client() {
                Ok(client) => match client.execute(lock_sql, &[&lock_tag]) {
                    Ok(_) => Ok(()),
                    Err(error) => Err(PgWorkerError::Transaction(
                        self.pg_err("advisory lock", &error),
                    )),
                },
                Err(error) => Err(error),
            };
            if let Err(error) = lock_outcome {
                self.tx_active = false;
                if self.client.as_ref().is_some_and(Client::is_closed) {
                    self.drop_client();
                } else if let Some(client) = self.client.as_mut() {
                    if let Err(rollback_error) = client.batch_execute("ROLLBACK") {
                        let _ = self.pg_err("begin rollback", &rollback_error);
                        self.drop_client();
                    } else {
                        self.sweep_closed_client();
                    }
                }
                return Err(error);
            }
        }
        Ok(())
    }

    pub(crate) fn commit_tx(&mut self) -> Result<(), PgWorkerError> {
        self.tx_active = false;
        let Some(client) = self.client.as_mut() else {
            return Err(PgWorkerError::Transaction(
                "commit failed: connection closed".to_owned(),
            ));
        };
        if client.is_closed() {
            self.drop_client();
            return Err(PgWorkerError::Transaction(
                "commit failed: connection closed".to_owned(),
            ));
        }
        client
            .batch_execute("COMMIT")
            .map_err(|error| PgWorkerError::Transaction(self.pg_err("commit", &error)))
    }

    pub(crate) fn rollback_tx(&mut self) -> Result<(), PgWorkerError> {
        self.tx_active = false;
        let Some(client) = self.client.as_mut() else {
            return Ok(());
        };
        if client.is_closed() {
            self.drop_client();
            return Ok(());
        }
        match client.batch_execute("ROLLBACK") {
            Ok(()) => {
                self.sweep_closed_client();
                Ok(())
            }
            Err(error) => {
                let fatal = is_connection_fatal_pg_error(&error)
                    || self.client.as_ref().is_some_and(Client::is_closed);
                // The session may still be inside the transaction, so never reuse it.
                self.drop_client();
                if fatal {
                    return Ok(());
                }
                Err(PgWorkerError::Transaction(redact_pg_error(
                    "rollback", &error,
                )))
            }
        }
    }
}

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
        let mut config =
            parse_postgres_url(database_url).map_err(|_| PgWorkerError::InvalidDatabaseUrl)?;
        config.connect_timeout(PG_CONNECT_TIMEOUT);
        let (job_tx, job_rx) = mpsc::sync_channel::<PgJob>(WORKER_QUEUE_CAPACITY);
        let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<(), PgWorkerError>>(1);

        let handle = thread::Builder::new()
            .name(thread_name.to_owned())
            .spawn(move || {
                let mut state = match connect_and_configure(&config) {
                    Ok(client) => {
                        if ready_tx.send(Ok(())).is_err() {
                            return;
                        }
                        PgWorkerState::new(config, client)
                    }
                    Err(error) => {
                        let _ = ready_tx.send(Err(error));
                        return;
                    }
                };
                while let Ok(job) = job_rx.recv() {
                    job(&mut state);
                    state.sweep_closed_client();
                }
            })
            .map_err(|error| PgWorkerError::Spawn(error.kind().to_string()))?;

        match ready_rx.recv() {
            Ok(Ok(())) => Ok(Self {
                sender: Mutex::new(Some(job_tx)),
                thread: Mutex::new(Some(handle)),
            }),
            Ok(Err(error)) => {
                drop(job_tx);
                let _ = handle.join();
                Err(error)
            }
            Err(_) => {
                drop(job_tx);
                let _ = handle.join();
                Err(PgWorkerError::Disconnected)
            }
        }
    }

    pub(crate) fn exec<T, E, F>(&self, job: F) -> Result<T, E>
    where
        T: Send + 'static,
        E: From<PgWorkerError> + Send + 'static,
        F: FnOnce(&mut PgWorkerState) -> Result<T, E> + Send + 'static,
    {
        let (reply_tx, reply_rx) = mpsc::sync_channel::<Result<T, E>>(1);
        let boxed: PgJob = Box::new(move |state| {
            let outcome = job(state);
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

fn detail_has_fatal_sqlstate(detail: &str) -> bool {
    ["(SQLSTATE 57P01)", "(SQLSTATE 57P02)", "(SQLSTATE 57P03)"]
        .iter()
        .any(|marker| detail.ends_with(marker))
        || detail.contains("(SQLSTATE 08")
}

fn is_connection_fatal_pg_error(error: &postgres::Error) -> bool {
    if error.is_closed() {
        return true;
    }
    if std::error::Error::source(error)
        .is_some_and(<dyn std::error::Error + 'static>::is::<std::io::Error>)
    {
        return true;
    }
    error.code().is_some_and(|state| {
        let code = state.code();
        matches!(code, "57P01" | "57P02" | "57P03") || code.starts_with("08")
    })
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
