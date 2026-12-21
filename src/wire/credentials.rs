use rustix::net::RecvAncillaryMessage;
use std::{io, os::fd::BorrowedFd};

#[cfg(any(target_os = "linux", target_os = "android"))]
mod platform {
	use super::*;
	pub use rustix::net::UCred;
	pub(crate) const SPACE: usize = rustix::cmsg_space!(ScmCredentials(1));
	pub(crate) fn enable(fd: BorrowedFd<'_>) -> io::Result<()> {
		Ok(rustix::net::sockopt::set_socket_passcred(fd, true)?)
	}
	pub(crate) fn decode(message: RecvAncillaryMessage<'_>) -> Option<UCred> {
		match message {
			RecvAncillaryMessage::ScmCredentials(credentials) => Some(credentials),
			_ => None,
		}
	}
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
mod platform {
	use super::*;
	use rustix::process::{Gid, Pid, Uid};
	#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash)]
	pub struct UCred {
		pub pid: Pid,
		pub uid: Uid,
		pub gid: Gid,
	}
	pub(crate) const SPACE: usize = 0;
	pub(crate) fn enable(_: BorrowedFd<'_>) -> io::Result<()> {
		Ok(())
	}
	pub(crate) fn decode(_: RecvAncillaryMessage<'_>) -> Option<UCred> {
		None
	}
}

pub use platform::UCred;
pub(crate) use platform::{SPACE, decode, enable};
