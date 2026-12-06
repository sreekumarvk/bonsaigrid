//! Geo/WAN replication: capture local mutations, buffer them durably, ship
//! them to a remote cluster, and apply inbound updates with configurable merge
//! policies (`LatestUpdate`, `HigherHits`, `PassThrough`, `PutIfAbsent`, `Discard`).
//!
//! Off the hot path: capture pushes to a per-thread SPSC fan-in ring and a WAN
//! thread owns all the disk and socket work. Active-active is loop-free because
//! inbound records apply via [`store::Store::apply_wan_with_policy`] (persist yes,
//! re-publish no).
pub mod compress;
pub mod consumer;
pub mod publisher;
pub mod queue;
pub mod record;
pub mod wire;

pub use consumer::{apply_batch, WanConsumer};
pub use publisher::WanPublisher;
pub use queue::WanQueue;
pub use record::{
    decode, decode_envelope, encode, encode_envelope_into, Decoded, DecodedEnvelope, WanEnvelope,
    WanOp, WanRecord,
};
pub use wire::{
    decode_msg, decode_msg_with_hits, encode_batch_framed, encode_msg, encode_sync_batch_framed,
    DecodedWanMsg, WanMsg, FLAG_COMPRESSED, FLAG_DELTA, FLAG_HITS, MAX_WAN_FRAME_BYTES,
};
