//! nodes share receive buffers, so one handler must never see another's message in its own

use std::{sync::Arc, time::Duration};
use strong_ipc::{FdVec, Handler, MAX_MESSAGE_SIZE, Message, Node, UCred};
use tokio::{
	sync::{Barrier, mpsc},
	time::timeout,
};

const PATIENCE: Duration = Duration::from_secs(20);

/// scribbles over its buffer and yields, so anyone else using it would show
struct Scribbler(mpsc::UnboundedSender<bool>);
impl Handler for Scribbler {
	async fn handle(&self, data: &mut [u8], _f: FdVec, _c: Option<UCred>) {
		let tag = data[0];
		let mut clean = data.iter().all(|b| *b == tag);
		data.fill(!tag);
		for _ in 0..3 {
			tokio::task::yield_now().await;
			clean &= data.iter().all(|b| *b == !tag);
		}
		let _ = self.0.send(clean);
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn busy_nodes_never_share_a_buffer() {
	let (tx, mut rx) = mpsc::unbounded_channel();
	let nodes: Vec<_> = (0..200)
		.map(|_| Node::new(Scribbler(tx.clone())).unwrap())
		.collect();
	for round in 0..50 {
		for (i, (_, r)) in nodes.iter().enumerate() {
			let len = 1 + (i * 97 + round * 31) % MAX_MESSAGE_SIZE;
			r.send(Message::from_data(vec![(i + round) as u8; len]))
				.await
				.unwrap();
		}
	}
	for _ in 0..200 * 50 {
		let clean = timeout(PATIENCE, rx.recv())
			.await
			.expect("a message got lost");
		assert!(clean.unwrap(), "a handler's buffer changed under it");
	}
}

struct Meets(Arc<Barrier>);
impl Handler for Meets {
	async fn handle(&self, _d: &mut [u8], _f: FdVec, _c: Option<UCred>) {
		self.0.wait().await;
	}
}

/// far more handlers than there are spare buffers, all stuck until the last one starts
#[tokio::test]
async fn handlers_waiting_on_each_other_never_run_out() {
	let barrier = Arc::new(Barrier::new(301));
	let nodes: Vec<_> = (0..300)
		.map(|_| Node::new(Meets(barrier.clone())).unwrap())
		.collect();
	for (_, r) in &nodes {
		r.send(Message::from_data(vec![1])).await.unwrap();
	}
	timeout(PATIENCE, barrier.wait())
		.await
		.expect("a handler never got a buffer");
}
