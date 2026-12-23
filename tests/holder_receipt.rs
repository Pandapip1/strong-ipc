//! The first application frame follows a holder transfer immediately.
//!
//! These are deliberately fresh capabilities.  A later frame on a long-lived holder can
//! hide a missing registration receipt, while the first one is the frame the setup
//! acknowledgement protects.

use std::{
	io::Read,
	os::fd::OwnedFd,
};
use strong_ipc::{FdVec, Handler, Message, Node, Ref, TrySendError};

struct Collector(tokio::sync::mpsc::UnboundedSender<(Vec<u8>, Vec<OwnedFd>)>);

impl Handler for Collector {
	async fn handle(
		&self,
		data: &mut [u8],
		fds: FdVec,
		_creds: Option<strong_ipc::UCred>,
	) {
		let _ = self.0.send((data.to_vec(), fds.into_iter().collect()));
	}
}

fn collector() -> (Node<Collector>, Ref, tokio::sync::mpsc::UnboundedReceiver<(Vec<u8>, Vec<OwnedFd>)>) {
	let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
	let (node, capability) = Node::new(Collector(tx)).unwrap();
	(node, capability, rx)
}

async fn next(
	rx: &mut tokio::sync::mpsc::UnboundedReceiver<(Vec<u8>, Vec<OwnedFd>)>,
) -> (Vec<u8>, Vec<OwnedFd>) {
	rx.recv().await.expect("collector closed")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn first_holder_frame_arrives_before_following_frames() {
	let (_node, capability, mut rx) = collector();
	capability.try_send(Message::from_data(b"first".to_vec())).unwrap();
	capability.try_send(Message::from_data(b"second".to_vec())).unwrap();
	assert_eq!(next(&mut rx).await.0, b"first");
	assert_eq!(next(&mut rx).await.0, b"second");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn first_holder_frame_keeps_payload_limit_at_the_sender() {
	let (_node, capability, mut rx) = collector();
	capability
		.send(Message::from_data(vec![1; strong_ipc::MAX_MESSAGE_SIZE]))
		.await
		.expect("largest accepted first frame");
	assert_eq!(next(&mut rx).await.0.len(), strong_ipc::MAX_MESSAGE_SIZE);

	let too_large = Message::from_data(vec![2; strong_ipc::MAX_MESSAGE_SIZE + 1]);
	assert!(matches!(capability.try_send(too_large), Err(TrySendError::TooLarge(_))));
}

struct Reply;

impl Handler for Reply {
	async fn handle(&self, data: &mut [u8], fds: FdVec, _creds: Option<strong_ipc::UCred>) {
		let Some(fd) = fds.into_iter().next() else {
			return;
		};
		let reply = Ref::from_owned_fd(fd);
		let _ = reply.try_send(Message::from_data(data.to_vec()));
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn first_holder_frame_forwards_a_reply_capability() {
	let (_reply, reply_capability) = Node::new(Reply).unwrap();
	let (_node, return_capability, mut rx) = collector();
	let mut first = Message::from_data(b"first capability".to_vec());
	first.add_ref(&return_capability);
	reply_capability.try_send(first).unwrap();
	assert_eq!(next(&mut rx).await.0, b"first capability");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn first_holder_frame_delivers_a_descriptor_before_eof() {
	let path = std::env::temp_dir().join(format!("strong-ipc-holder-receipt-{}", std::process::id()));
	std::fs::write(&path, b"receipt descriptor").unwrap();
	let file = std::fs::File::open(&path).unwrap();
	let (_node, capability, mut rx) = collector();
	let mut first = Message::from_data(b"descriptor".to_vec());
	first.add_fd(OwnedFd::from(file));
	capability.try_send(first).unwrap();
	let (data, fds) = next(&mut rx).await;
	assert_eq!(data, b"descriptor");
	assert_eq!(fds.len(), 1, "one descriptor");
	let mut received = std::fs::File::from(fds.into_iter().next().unwrap());
	let mut contents = String::new();
	received.read_to_string(&mut contents).unwrap();
	assert_eq!(contents, "receipt descriptor");
	drop(capability);
	_node.death_notification().await;
	let _ = std::fs::remove_file(path);
}
