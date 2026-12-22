use std::{
	io::Read,
	path::PathBuf,
	process::{Command, Stdio},
	time::Duration,
};
use strong_ipc::{FdVec, Handler, Message, Node, Ref, RefFsBinding, UCred};
use tokio::sync::mpsc;

const HOST: &str = "STRONG_IPC_IDENTITY_TEST_HOST";
const PUBLISHER: &str = "STRONG_IPC_IDENTITY_TEST_PUBLISHER";

struct Receiver(mpsc::UnboundedSender<(Vec<u8>, Option<UCred>)>);

impl Handler for Receiver {
	async fn handle(&self, data: &mut [u8], _: FdVec, sender: Option<UCred>) {
		self.0.send((data.to_vec(), sender)).unwrap();
	}
}

#[tokio::test]
async fn named_publisher_can_delegate_a_remote_node() {
	if let Some(host) = std::env::var_os(HOST) {
		let remote = Ref::connect(host).await.unwrap();
		let _binding = RefFsBinding::new(remote.clone(), std::env::var_os(PUBLISHER).unwrap()).unwrap();
		remote.send(Message::from_data(b"ready".to_vec())).await.unwrap();
		tokio::task::spawn_blocking(|| std::io::stdin().read_to_end(&mut Vec::new())).await.unwrap().unwrap();
		return;
	}
	let path = |role| -> PathBuf {
		std::env::temp_dir().join(format!("sip-{}-{role}", std::process::id()))
	};
	let (tx, mut rx) = mpsc::unbounded_channel();
	let (_node, canonical) = Node::new(Receiver(tx)).unwrap();
	let host = RefFsBinding::new(canonical.clone(), path("host")).unwrap();
	let publisher = path("publisher");
	let mut child = Command::new(std::env::current_exe().unwrap())
		.args(["--exact", "named_publisher_can_delegate_a_remote_node"])
		.env(HOST, host.path()).env(PUBLISHER, &publisher).stdin(Stdio::piped()).stdout(Stdio::piped())
		.spawn().unwrap();
	let limit = Duration::from_secs(10);
	let (ready, sender) = tokio::time::timeout(limit, rx.recv()).await.unwrap().unwrap();
	assert_eq!(ready, b"ready");
	check_sender(sender, child.id());
	let (delegated, peer) = Ref::connect_with_peer_credentials(&publisher).await.unwrap();
	assert!(canonical.is_same(&delegated));
	assert_eq!(peer.uid(), rustix::process::geteuid().as_raw());
	assert_eq!(peer.gid(), rustix::process::getegid().as_raw());
	check_peer_pid(peer.pid(), child.id());
	delegated.send(Message::from_data(b"returned".to_vec())).await.unwrap();
	let (returned, sender) = tokio::time::timeout(limit, rx.recv()).await.unwrap().unwrap();
	assert_eq!(returned, b"returned");
	check_sender(sender, std::process::id());
	drop(child.stdin.take());
	let output = child.wait_with_output().unwrap();
	assert!(output.status.success(), "publisher child failed: {}", String::from_utf8_lossy(&output.stdout));
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn check_sender(sender: Option<UCred>, pid: u32) {
	assert_eq!(sender.unwrap().pid.as_raw_nonzero().get() as u32, pid);
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
fn check_sender(sender: Option<UCred>, _: u32) {
	assert!(sender.is_none());
}

#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
fn check_peer_pid(pid: Option<i32>, child: u32) {
	assert_eq!(pid, Some(child as i32));
}

#[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android")))]
fn check_peer_pid(pid: Option<i32>, child: u32) {
	if let Some(pid) = pid {
		assert_eq!(pid as u32, child);
	}
}
