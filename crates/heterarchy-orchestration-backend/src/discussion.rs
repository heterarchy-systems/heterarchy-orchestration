//! Axum HTTP/SSE adapter and backward-compatible re-exports for the durable
//! Discussion Room engine.

mod routes;

#[cfg(test)]
mod tests;

pub use heterarchy_discussion_engine::discussion::wire;
pub(crate) use heterarchy_discussion_engine::discussion::{DiscussionManager, engine, handoff};
#[cfg(test)]
pub(crate) use heterarchy_discussion_engine::discussion::{prompt, store};
pub(crate) use routes::routes;
