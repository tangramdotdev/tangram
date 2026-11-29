use {
	super::{Message, State},
	std::{
		path::Path,
		sync::atomic::{AtomicBool, Ordering},
	},
	tangram_client::prelude::*,
	tangram_server_checkin_core::{File, Graph, Node, Variant},
	tangram_util::fs::Temp,
	tokio::sync::mpsc::{self, error::TrySendError},
};

#[cfg(target_os = "linux")]
mod linux;

#[test]
fn overflow_after_queue_drains_notifies_receiver() {
	// Fill the channel and fail to send another event.
	let (sender, mut receiver) = mpsc::channel(1);
	let overflowed = AtomicBool::new(false);
	assert!(sender.try_send(message()).is_ok());
	let Err(TrySendError::Full(message)) = sender.try_send(message()) else {
		panic!("expected a full channel");
	};

	// Drain the channel before the callback records the overflow.
	assert!(receiver.try_recv().is_ok());
	assert!(!overflowed.swap(false, Ordering::SeqCst));
	assert!(receiver.try_recv().is_err());

	// Finish the callback and require another message to observe the overflow.
	State::resend_after_overflow(&overflowed, &sender, message);
	assert!(receiver.try_recv().is_ok());
	assert!(overflowed.swap(false, Ordering::SeqCst));
}

#[test]
fn overflow_while_queue_is_full_does_not_block() {
	// Fill the channel and fail to send another event.
	let (sender, mut receiver) = mpsc::channel(1);
	let overflowed = AtomicBool::new(false);
	assert!(sender.try_send(message()).is_ok());
	let Err(TrySendError::Full(message)) = sender.try_send(message()) else {
		panic!("expected a full channel");
	};

	// Finish the callback while the channel is full and observe the overflow with the queued message.
	State::resend_after_overflow(&overflowed, &sender, message);
	assert!(receiver.try_recv().is_ok());
	assert!(overflowed.swap(false, Ordering::SeqCst));
	assert!(receiver.try_recv().is_err());
}

#[test]
fn rewriting_a_file_with_the_same_size_changes_its_path() {
	// Create two files and add them to a graph with their metadata.
	let temp = Temp::new().unwrap();
	std::fs::create_dir_all(temp.path()).unwrap();
	let changed = temp.path().join("changed");
	let unchanged = temp.path().join("unchanged");
	std::fs::write(&changed, "aaaa").unwrap();
	std::fs::write(&unchanged, "aaaa").unwrap();
	let mut graph = Graph::default();
	insert_file(&mut graph, &changed);
	insert_file(&mut graph, &unchanged);

	// Rewrite one file in place with the same size, and set a later modification time, so that the rewrite is distinguishable on file systems with coarse timestamps.
	let modified = std::fs::symlink_metadata(&changed)
		.unwrap()
		.modified()
		.unwrap();
	let file = std::fs::OpenOptions::new()
		.write(true)
		.truncate(true)
		.open(&changed)
		.unwrap();
	std::io::Write::write_all(&mut &file, b"bbbb").unwrap();
	file.set_modified(modified + std::time::Duration::from_secs(1))
		.unwrap();

	// Only the rewritten file's path has changed.
	let paths = State::changed_paths(&graph, 0);
	assert_eq!(paths, vec![changed]);
}

fn insert_file(graph: &mut Graph, path: &Path) {
	let index = graph.next;
	graph.next += 1;
	let file = File {
		contents: None,
		dependencies: std::collections::BTreeMap::new(),
		executable: false,
		module: None,
	};
	let node = Node {
		artifact: None,
		edge: None,
		id: None,
		lock_index: None,
		metadata: None,
		object_children: im::HashSet::default(),
		object_complete: false,
		path: Some(path.to_owned()),
		path_metadata: Some(std::fs::symlink_metadata(path).unwrap()),
		permissions: tg::authorization::permission::object::Set::empty(),
		referrers: im::HashSet::default(),
		solvable: false,
		solved: true,
		storage: tg::object::storage::Set::NODE,
		variant: Variant::File(file),
	};
	graph.nodes.insert(index, Box::new(node));
	graph.paths.insert(path, index);
}

fn message() -> Message {
	Message {
		event: notify::Event::new(notify::EventKind::Any),
		sender: None,
	}
}
