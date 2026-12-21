use std::io::{self, IoSlice};

pub(super) struct PendingFrame<'a> {
	header: &'a [u8],
	payload: &'a [u8],
	written: usize,
}

impl<'a> PendingFrame<'a> {
	pub(super) fn new(header: &'a [u8], payload: &'a [u8]) -> io::Result<Self> {
		if header.is_empty() {
			return Err(io::Error::new(io::ErrorKind::InvalidInput, "empty frame header"));
		}
		Ok(Self { header, payload, written: 0 })
	}

	pub(super) fn resume(header: &'a [u8], payload: &'a [u8], written: usize) -> io::Result<Self> {
		let mut frame = Self::new(header, payload)?;
		if written > header.len() + payload.len() {
			return Err(io::ErrorKind::InvalidInput.into());
		}
		frame.written = written;
		Ok(frame)
	}

	pub(super) fn written(&self) -> usize {
		self.written
	}

	pub(super) fn send_part(
		&mut self,
		send: impl FnOnce(&[IoSlice<'_>], bool) -> io::Result<usize>,
	) -> io::Result<bool> {
		let mut parts = [IoSlice::new(self.header), IoSlice::new(self.payload)];
		let mut remaining = parts.as_mut_slice();
		IoSlice::advance_slices(&mut remaining, self.written);
		if remaining.is_empty() {
			return Ok(true);
		}
		let written = send(remaining, self.written == 0)?;
		if written == 0 {
			return Err(io::ErrorKind::WriteZero.into());
		}
		self.written += written;
		IoSlice::advance_slices(&mut remaining, written);
		Ok(remaining.is_empty())
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn resumes_partial_writes_without_resending_rights() {
		let mut frame = PendingFrame::new(b"ab", b"cde").unwrap();
		let mut bytes = Vec::new();
		let mut rights_deliveries = 0;
		for expected in b"abcde" {
			let blocked = frame.send_part(|_, attach| {
				assert_eq!(attach, bytes.is_empty());
				Err(io::ErrorKind::WouldBlock.into())
			});
			assert_eq!(blocked.unwrap_err().kind(), io::ErrorKind::WouldBlock);
			let done = frame.send_part(|parts, attach| {
				rights_deliveries += usize::from(attach);
				bytes.push(parts[0][0]);
				Ok(1)
			}).unwrap();
			assert_eq!(bytes.last(), Some(expected));
			assert_eq!(done, bytes == b"abcde");
		}
		assert_eq!(rights_deliveries, 1);
		assert!(frame.send_part(|_, _| panic!("completed frame was sent again")).unwrap());
	}
	#[test]
	fn queued_continuation_starts_after_inline_bytes() {
		let mut inline = PendingFrame::new(b"head", b"body").unwrap();
		assert!(!inline.send_part(|_, attach| { assert!(attach); Ok(5) }).unwrap());
		let mut queued = PendingFrame::resume(b"head", b"body", inline.written()).unwrap();
		assert!(queued.send_part(|parts, attach| {
			assert!(!attach);
			assert_eq!(parts[0].as_ref(), b"ody");
			Ok(parts[0].len())
		}).unwrap());
	}

}
