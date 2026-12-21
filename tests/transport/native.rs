use rustix::net::{RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags};
use std::{io::IoSliceMut, mem::MaybeUninit, os::fd::OwnedFd};
type FdVec = Vec<OwnedFd>;
#[path = "../../src/wire/authority.rs"]
mod authority;
#[path = "../../src/wire/descriptors.rs"]
mod descriptors;
#[path = "../../src/wire/frame.rs"]
mod frame;

#[test]
fn publish_survives_closed_peer() {
	use std::os::{fd::AsFd, unix::net::UnixStream};
	let (publisher, peer) = UnixStream::pair().unwrap();
	drop(peer);

	let file = std::fs::File::open("/dev/null").unwrap();
	assert!(authority::open(publisher.as_fd(), file.as_fd(), descriptors::SEND_FLAGS).is_err());
}
