//! Durable Discussion Room session execution, SQLite persistence, prompt assembly,
//! and wire contracts.

mod backoff;
pub mod blueprint;
pub mod engine;
pub mod handoff;
mod personas;
pub mod prompt;
pub mod store;
pub mod wire;

#[cfg(test)]
mod tests;

pub use engine::DiscussionManager;
