//! BonsaiGrid server: io_uring reactor, handshake wiring, and dispatch.

pub mod bootstrap;
pub mod catalog;
pub mod cdc;
pub mod cluster_coordinator;
pub mod config;
pub mod discovery;
pub mod entry_processor;
pub mod events;
pub mod executor;
pub mod handlers;
pub mod jdbc;
pub mod jobs;
pub mod kafka;
pub mod logging;
pub mod map_store;
pub mod member_thread;
pub mod membership;
pub mod memcache;
pub mod metrics;
pub mod migration;
pub mod persist_thread;
pub mod reactor;
pub mod resp;
pub mod shutdown;
#[cfg(test)]
mod sim;
pub mod sql_stream;
pub mod txn;
pub mod ui;
pub mod wan_thread;
