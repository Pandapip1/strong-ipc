//! a handler that never returns keeps its node alive past every ref to it
//!
//! the receive loop only reads the hangup once the current `handle` returns, so any
//! deadlock inside a handler, a lock inversion or waiting on a message queued behind
//! itself, turns into a node that cannot die. these pin down which ways out still work

use std::{
	sync::{Arc, Weak},
	time::Duration,
};
use strong_ipc::{FdVec, Handler, Message, Node, UCred};
use tokio::{sync::Notify, time::timeout};

const SETTLE: Duration = Duration::from_millis(200);
const PATIENCE: Duration = Duration::from_secs(2);

#[derive(Default)]
struct Stuck {
	entered: Notify,
	gate: Notify,
}
impl Handler for Stuck {
	async fn handle(&self, _d: &mut [u8], _f: FdVec, _c: Option<UCred>) {
		self.entered.notify_one();
		self.gate.notified().await;
	}
}

/// waits on a message that can only be handled after it returns
#[derive(Default)]
struct WaitsOnItsOwnQueue {
	entered: Notify,
	second: Notify,
}
impl Handler for WaitsOnItsOwnQueue {
	async fn handle(&self, data: &mut [u8], _f: FdVec, _c: Option<UCred>) {
		if data[0] == 1 {
			self.entered.notify_one();
			self.second.notified().await;
		} else {
			self.second.notify_one();
		}
	}
}

async fn freed<T>(weak: &Weak<T>) -> bool {
	timeout(PATIENCE, async {
		while weak.strong_count() != 0 {
			tokio::time::sleep(Duration::from_millis(5)).await;
		}
	})
	.await
	.is_ok()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stuck_handler_keeps_a_service_alive_past_its_last_ref() {
	let handler = Arc::new(Stuck::default());
	let weak = Arc::downgrade(&handler);
	let (node, r) = Node::new_raw(handler.clone()).unwrap();
	let death = node.death_notifier();
	node.to_service();

	r.try_send(Message::from_data(vec![1])).unwrap();
	timeout(PATIENCE, handler.entered.notified())
		.await
		.expect("handler never ran");
	drop(r);

	tokio::time::sleep(SETTLE).await;
	assert!(
		!death.is_dead(),
		"the hangup was seen while a handler was still running"
	);

	handler.gate.notify_one();
	drop(handler);
	timeout(PATIENCE, death.wait())
		.await
		.expect("the service never died once its handler returned");
	assert!(freed(&weak).await, "the handler outlived its service");
}

/// a service has no abort handle, so this is the case a deadlocked service never leaves
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_handler_waiting_on_its_own_queue_never_lets_the_service_die() {
	let handler = Arc::new(WaitsOnItsOwnQueue::default());
	let weak = Arc::downgrade(&handler);
	let (node, r) = Node::new_raw(handler.clone()).unwrap();
	let death = node.death_notifier();
	node.to_service();

	r.try_send(Message::from_data(vec![1])).unwrap();
	r.try_send(Message::from_data(vec![2])).unwrap();
	timeout(PATIENCE, handler.entered.notified())
		.await
		.expect("handler never ran");
	drop(r);
	drop(handler);

	tokio::time::sleep(SETTLE).await;
	assert!(!death.is_dead(), "the second message overtook the first");
	assert!(
		weak.strong_count() != 0,
		"a deadlocked service let go of its handler"
	);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_a_node_frees_a_handler_stuck_mid_call() {
	let handler = Arc::new(WaitsOnItsOwnQueue::default());
	let weak = Arc::downgrade(&handler);
	let (node, r) = Node::new_raw(handler.clone()).unwrap();
	let death = node.death_notifier();

	r.try_send(Message::from_data(vec![1])).unwrap();
	r.try_send(Message::from_data(vec![2])).unwrap();
	timeout(PATIENCE, handler.entered.notified())
		.await
		.expect("handler never ran");
	drop(handler);

	drop(node);
	timeout(PATIENCE, death.wait())
		.await
		.expect("dropping the node did not end its receive loop");
	assert!(
		freed(&weak).await,
		"the abort left the stuck handler call alive"
	);
	drop(r);
}
