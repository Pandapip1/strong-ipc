//! The private holder stream and its bounded queue of pending application frames.

use crate::{
	error::{SendError, TrySendError},
	message::Message,
	wire::Reactive,
};
use std::{
	os::fd::{AsFd, OwnedFd},
	sync::{
		Arc,
		atomic::{AtomicBool, AtomicUsize, Ordering},
	},
};
use tokio::sync::mpsc;

/// how many messages may wait here before a sender is told to back off
const DEPTH: usize = 8;

pub(crate) struct Outbox {
	sender: mpsc::Sender<(Message, usize)>,
	inline: std::sync::Mutex<OwnedFd>,
	ready: Arc<AtomicBool>,
	/// messages handed to the drain task that aren't on the wire yet
	///
	/// gates the inline fast path in [`crate::Ref::try_send`]: while anything is
	/// waiting, a message that skipped the queue would overtake it, so everyone queues
	/// until the backlog is gone. the task decrements only *after* its `sendmsg` returns,
	/// so the message it is holding mid-send still counts
	pending: Arc<AtomicUsize>,
}

impl Outbox {
	pub(crate) fn build(
		fd: &OwnedFd,
		runtime: Option<&tokio::runtime::Handle>,
	) -> std::io::Result<Self> {
		let runtime = runtime
			.cloned()
			.unwrap_or_else(tokio::runtime::Handle::current);

		// the drain task needs the socket *in* the reactor, so give it a dup and leave
		// the `Ref`'s own fd unregistered. both name the same open file description, so a
		// send on either is a send on the same socket, and ordering between them holds
		//
		// the `enter()` guard is load-bearing: registering with the reactor requires
		// runtime *context*, and holding a `Handle` is not the same thing. without it a
		// `try_send` from a non-runtime thread panics with "there is no reactor
		// running" the moment its socket backs up
		let (authority, socket, inline, node_end) = {
			let _guard = runtime.enter();
			let (holder, node_end) = crate::wire::socketpair()?;
			crate::wire::credentials::enable(node_end.as_fd())?;
			(
				Reactive::new(fd.try_clone()?)?,
				Reactive::new(holder.try_clone()?)?,
				holder,
				Reactive::new(node_end)?,
			)
		};

		let (sender, receiver) = mpsc::channel(DEPTH);
		let pending = Arc::new(AtomicUsize::new(0));
		// deliberately not an AbortOnDrop: once the last `Ref` goes, mpsc closes the
		// channel but still drains what's queued before `recv()` gives `None`. aborting
		// would race with in-flight sends and lose them
		let queued = pending.clone();
		let ready = Arc::new(AtomicBool::new(false));
		let active = ready.clone();
		runtime.spawn(async move {
			let result = async {
				authority.open_holder(node_end.as_fd()).await?;
				node_end.wait_holder_receipt_ack().await?;
				drop(node_end);
				active.store(true, Ordering::Release);
				Self::drain(receiver, socket, queued).await
			}.await;
			if let Err(error) = result {
				eprintln!("strong-ipc: application send failed: {error}");
			}
		});
		Ok(Self { sender, pending, inline: std::sync::Mutex::new(inline), ready })
	}

	/// is anything still waiting to reach the wire?
	///
	/// while this is true the inline fast path must stay shut, or a new message would
	/// overtake one already queued
	pub(crate) fn is_backed_up(&self) -> bool {
		self.pending.load(Ordering::Acquire) != 0
	}

	/// queue `message` behind whatever is already waiting, or give it straight back
	#[allow(clippy::result_large_err)]
	pub(crate) fn push(&self, message: Message) -> Result<(), TrySendError> {
		let inline = self.inline.lock().expect("application stream lock poisoned");
		let permit = match self.sender.try_reserve() {
			Ok(permit) => permit,
			Err(mpsc::error::TrySendError::Full(())) => return Err(TrySendError::Full(message)),
			Err(mpsc::error::TrySendError::Closed(())) => return Err(TrySendError::Closed(message)),
		};
		let offset = if self.ready.load(Ordering::Acquire) && !self.is_backed_up() {
			match crate::wire::send_now(inline.as_fd(), &message) {
				Ok((true, _)) => return Ok(()),
				Ok((false, offset)) => offset,
				Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => 0,
				Err(_) => return Err(TrySendError::Closed(message)),
			}
		} else {
			0
		};
		self.pending.fetch_add(1, Ordering::Relaxed);
		permit.send((message, offset));
		Ok(())
	}

	/// queue `message`, waiting for room if the queue is full
	///
	/// takes the slot *before* claiming it in `pending`, so the window between the claim
	/// and the push stays as tight as [`Outbox::push`]'s. Incrementing first and then
	/// awaiting would hold the inline fast path shut for the entire wait
	pub(crate) async fn send(&self, message: Message) -> Result<(), SendError> {
		let Ok(permit) = self.sender.reserve().await else {
			return Err(SendError::Closed(message));
		};
		self.pending.fetch_add(1, Ordering::Relaxed);
		let _guard = self.inline.lock().expect("application stream lock poisoned");
		permit.send((message, 0));
		Ok(())
	}

	async fn drain(
		mut message_rx: mpsc::Receiver<(Message, usize)>,
		socket: Reactive,
		pending: Arc<AtomicUsize>,
	) -> std::io::Result<()> {
		loop {
			let Some((message, offset)) = message_rx.recv().await else {
				return socket.finish().await;
			};
			// the same `wire::send_now` the inline fast path uses, with readiness in
			// front of it — one implementation, so the two paths cannot drift apart
			let result = socket.send(&message, offset).await;
			// released only now, so the fast path stays shut until this really is on the
			// wire. on error too — the message is gone either way, and leaving the count
			// raised would wedge the fast path forever
			if let Err(error) = result {
				message_rx.close();
				return Err(error);
			}
			pending.fetch_sub(1, Ordering::Release);
		}
	}
}
