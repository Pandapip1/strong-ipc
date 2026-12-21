use super::FdVec;
use rustix::net::{RecvFlags, SendFlags};
use std::{io, os::fd::OwnedFd};

#[cfg(target_vendor = "apple")]
mod platform {
	use super::*;
	use rustix::io::{FdFlags, fcntl_setfd};

	pub(super) const FLAGS: RecvFlags = RecvFlags::empty();

	pub(super) const SEND: SendFlags = SendFlags::DONTWAIT.union(SendFlags::from_bits_retain(libc::MSG_NOSIGNAL as _));

	pub(super) fn prepare(fd: OwnedFd) -> io::Result<OwnedFd> {
		fcntl_setfd(&fd, FdFlags::CLOEXEC)?;
		Ok(fd)
	}
}

#[cfg(not(target_vendor = "apple"))]
mod platform {
	use super::*;

	pub(super) const FLAGS: RecvFlags = RecvFlags::CMSG_CLOEXEC;

	pub(super) const SEND: SendFlags = SendFlags::DONTWAIT.union(SendFlags::NOSIGNAL);

	pub(super) fn prepare(fd: OwnedFd) -> io::Result<OwnedFd> {
		Ok(fd)
	}
}

pub(super) const RECV_FLAGS: RecvFlags = platform::FLAGS;

pub(super) fn collect(fds: &mut FdVec, received: impl Iterator<Item = OwnedFd>) -> io::Result<()> {
	for fd in received {
		fds.push(platform::prepare(fd)?);
	}
	Ok(())
}


pub(super) const SEND_FLAGS: SendFlags = platform::SEND;

