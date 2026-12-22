//! Capability-based IPC over framed Unix streams.
//!
//! A [`Ref`] holds a canonical socket descriptor. Forwarding it through
//! `SCM_RIGHTS` preserves its identity. On its first send, a holder opens a
//! private stream through that authority. Subsequent sends can write inline.
//! Backpressure and partial writes retain the original frame in a bounded queue.
//! [`RefFsBinding`] publishes a capability at a filesystem path.
//!
//! Each frame has a big-endian payload length followed by the payload.
//! Attached descriptors travel with the first header byte. Linux authenticates
//! each application's message credentials through the kernel.
//!
//! # Module map
//!
//! The crate is `forbid(unsafe_code)`: every syscall goes through `rustix`'s typed,
//! safe wrappers, so there is no raw `msghdr` construction anywhere.
//!
//! | module | what lives there |
//! |---|---|
//! | [`wire`] | the only code that talks to the kernel — every syscall in the crate |
//! | `message` | [`Message`], [`FdVec`] — payload plus attached capabilities |
//! | `capability` | [`Ref`] and its two-tier send |
//! | `outbox` | the private holder stream and its partial-write queue |
//! | `node` | [`Handler`], [`Node`], [`BoundNode`], and the receive loop |
//! | `death` | the latch behind [`Node::is_dead`]; `Ref`'s answer comes from the kernel |
//!
//! # Knowing when the other end is gone
//!
//! [`Ref::is_dead`] and [`Ref::death_notification`] answer for the node behind a
//! capability, so you can drop a `Ref` that leads nowhere without first losing a message
//! to [`TrySendError::Closed`]. `is_dead` is one `ppoll` and keeps the `Ref` out of the
//! reactor; awaiting the notification is what finally registers it, once per `Ref` that
//! ever asks.
//!
//! [`Node`] has the mirror pair, answering "can anyone still reach me?". That works
//! because [`Node::new`] hands the node's one capability *back to you* rather than
//! keeping it — a node holding a `Ref` to itself could never see its own socket hang up.
//! So dropping the last `Ref` ends the node's receive loop, and [`Node::is_dead`] says
//! so.
//!
//! That is also all [`Node::to_service`] is: a node whose handle you gave up, left to be
//! ended by its own last `Ref` rather than by you dropping it. It stores nothing and
//! spawns nothing, because the receive loop was always the thing holding the handler.

#![forbid(unsafe_code)]

mod capability;
mod death;
mod error;
#[cfg(feature = "local-handlers")]
mod local;
mod message;
mod node;
mod outbox;
pub mod wire;

pub use capability::{Ref, RefFsBinding};
pub use death::DeathNotifier;
pub use error::{NodeError, SendError, TrySendError};
pub use message::{FdVec, Message};
pub use node::{Handler, Node};
pub use wire::{
	EXPECTED_ANCILLARY_BUFFER_SIZE, MAX_FDS, MAX_MESSAGE_SIZE, fd_limit, maximize_fd_limit,
	set_fd_limit,
};

/// the peer's credentials, as reported by `SCM_CREDENTIALS`
///
/// re-exported so implementing [`Handler`] doesn't require naming one of our
/// dependencies — the type appears in the trait, so it is part of this crate's API
/// whether or not we own it
pub use wire::credentials::UCred;
pub use tokio::net::unix::UCred as ConnectionPeerCredentials;

#[cfg(test)]
mod tests {
	use super::*;

	/// `Message` is moved by value on every send, including back out of a failed
	/// `try_send`, so its inline descriptor storage has to stay small
	///
	/// sizing the SmallVec by `MAX_FDS` instead of `EXPECTED_FDS` put roughly four
	/// kilobytes on the stack per message, which is what made clippy's `result_large_err`
	/// fire and had to be silenced crate-wide
	#[test]
	fn message_stays_small() {
		assert!(
			size_of::<Message>() <= 256,
			"Message is {} B — check the inline capacity of its descriptor list",
			size_of::<Message>()
		);
		assert!(
			size_of::<FdVec>() <= 128,
			"FdVec is {} B",
			size_of::<FdVec>()
		);
	}
}
