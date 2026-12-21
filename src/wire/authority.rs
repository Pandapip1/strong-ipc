use rustix::net::{
	self, SendAncillaryBuffer, SendAncillaryMessage, SendFlags,
};
use super::{FdVec, IoSliceMut, MaybeUninit, OwnedFd, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags};
use std::{
	io::{self, IoSlice},
	os::fd::BorrowedFd,
};

const OPEN: [u8; 1] = [0];

pub(super) fn open(
	authority: BorrowedFd<'_>,
	node_end: BorrowedFd<'_>,
	flags: SendFlags,
) -> io::Result<()> {
	let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
	let mut control = SendAncillaryBuffer::new(&mut space);
	let rights = [node_end];
	if !control.push(SendAncillaryMessage::ScmRights(&rights)) {
		return Err(io::Error::new(io::ErrorKind::InvalidInput, "open request descriptor does not fit"));
	}
	let count = net::sendmsg(authority, &[IoSlice::new(&OPEN)], &mut control, flags)?;
	if count != OPEN.len() {
		return Err(io::ErrorKind::WriteZero.into());
	}
	Ok(())
}

pub(super) fn receive(authority: BorrowedFd<'_>, expected: net::SocketType) -> io::Result<OwnedFd> {
	let mut command = [0; OPEN.len()];
	let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
	let mut control = RecvAncillaryBuffer::new(&mut space);
	let msg = net::recvmsg(authority, &mut [IoSliceMut::new(&mut command)], &mut control,
		RecvFlags::DONTWAIT | super::descriptors::RECV_FLAGS)?;
	let mut rights = FdVec::new();
	for attachment in control.drain() {
		if let RecvAncillaryMessage::ScmRights(received) = attachment {
			super::descriptors::collect(&mut rights, received)?;
		}
	}
	if msg.bytes == 0 {
		return Err(io::ErrorKind::UnexpectedEof.into());
	}
	if msg.flags.contains(ReturnFlags::CTRUNC) || command != OPEN || rights.len() != 1 {
		return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid capability transfer"));
	}
	let fd = rights.pop().expect("one descriptor");
	let invalid_endpoint = |error| io::Error::new(io::ErrorKind::InvalidData, error);
	if net::getsockname(&fd).map_err(invalid_endpoint)?.address_family() != net::AddressFamily::UNIX || net::sockopt::socket_type(&fd).map_err(invalid_endpoint)? != expected {
		return Err(io::Error::new(io::ErrorKind::InvalidData, "unexpected capability socket family or type"));
	}
	Ok(fd)
}

#[cfg(test)]
mod tests {
	use super::*;
	use rustix::io::{FdFlags, fcntl_getfd};
	use std::{
		io::{Read, Write},
		os::{fd::AsFd, unix::net::UnixStream},
	};

	#[test]
	fn transferred_stream_names_the_original_peer_and_closes_on_exec() {
		let (publisher, lookup) = UnixStream::pair().unwrap();
		let (capability, mut peer) = UnixStream::pair().unwrap();
		open(publisher.as_fd(), capability.as_fd(), SendFlags::empty()).unwrap();
		drop(capability);
		let received = receive(lookup.as_fd(), net::SocketType::STREAM).unwrap();
		assert!(fcntl_getfd(&received).unwrap().contains(FdFlags::CLOEXEC));
		let mut stream = UnixStream::from(received);
		stream.write_all(b"x").unwrap();
		let mut byte = [0];
		peer.read_exact(&mut byte).unwrap();
		assert_eq!(&byte, b"x");
		drop(stream);
		assert_eq!(peer.read(&mut byte).unwrap(), 0);
	}

	#[test]
	fn rejects_missing_descriptor_and_non_socket_descriptor() {
		let (mut publisher, lookup) = UnixStream::pair().unwrap();
		publisher.write_all(&OPEN).unwrap();
		assert_eq!(receive(lookup.as_fd(), net::SocketType::STREAM).unwrap_err().kind(), io::ErrorKind::InvalidData);
		let file = std::fs::File::open("/dev/null").unwrap();
		open(publisher.as_fd(), file.as_fd(), SendFlags::empty()).unwrap();
		assert!(receive(lookup.as_fd(), net::SocketType::STREAM).is_err());
	}


	#[test]
	fn rejects_datagram_in_stream_role() {
		use std::os::unix::net::UnixDatagram;
		let (publisher, lookup) = UnixStream::pair().unwrap();
		let (datagram, _peer) = UnixDatagram::pair().unwrap();
		open(publisher.as_fd(), datagram.as_fd(), SendFlags::empty()).unwrap();
		assert_eq!(receive(lookup.as_fd(), net::SocketType::STREAM).unwrap_err().kind(), io::ErrorKind::InvalidData);
	}

	#[test]
	fn queued_data_survives_holder_exit_before_registration() {
		let (publisher, lookup) = UnixStream::pair().unwrap();
		let (mut holder, node_end) = UnixStream::pair().unwrap();
		open(publisher.as_fd(), node_end.as_fd(), SendFlags::empty()).unwrap();
		drop(node_end);
		holder.write_all(b"queued").unwrap();
		drop(holder);
		let received = receive(lookup.as_fd(), net::SocketType::STREAM).unwrap();
		let mut data = Vec::new();
		UnixStream::from(received).read_to_end(&mut data).unwrap();
		assert_eq!(data, b"queued");
	}

}
