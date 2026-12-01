//! Durable Discussion Room session execution, SQLite persistence, and SSE streaming.

mod backoff;
mod engine;
mod handoff;
mod personas;
pub(crate) mod prompt;
mod routes;
mod store;
pub mod wire;

#[cfg(test)]
mod tests;

pub(crate) use engine::DiscussionManager;
pub(crate) use routes::routes;
