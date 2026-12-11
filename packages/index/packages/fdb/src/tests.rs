use {
	super::Index,
	foundationdb as fdb,
	futures::FutureExt as _,
	std::{
		collections::BTreeMap,
		ops::ControlFlow,
		panic::AssertUnwindSafe,
		sync::{Mutex, OnceLock, mpsc},
		thread::JoinHandle,
	},
	tangram_client::prelude::*,
};

mod checkout;
mod node;
mod object;
mod process;
mod read;
mod sandbox;
mod scheduler;

static NETWORK: OnceLock<Mutex<Option<Network>>> = OnceLock::new();

struct Network {
	sender: mpsc::Sender<()>,
	thread: JoinHandle<()>,
}

/// Create the arg for an update of a kind that is not a usage aggregation.
pub(crate) fn update_arg(
	kind: tangram_index::update::Kind,
	batch_size: usize,
	partition_start: u64,
	partition_end: u64,
) -> tangram_index::update::Arg {
	tangram_index::update::Arg {
		batch_size,
		delta_time_to_live: std::time::Duration::ZERO,
		kind,
		now: jiff::Timestamp::UNIX_EPOCH,
		partition_end,
		partition_start,
	}
}

pub(crate) async fn run(options: &crate::Options, test: impl AsyncFnOnce(&Index)) {
	NETWORK.get_or_init(|| {
		// Boot and stop the network on one thread, because stopping the network requires the thread local state that booting it creates.
		let (ready_sender, ready_receiver) = mpsc::channel();
		let (sender, receiver) = mpsc::channel::<()>();
		let thread = std::thread::spawn(move || {
			// SAFETY: The network is initialized once and outlives every test database and runtime.
			let network = unsafe { fdb::boot() };
			ready_sender.send(()).unwrap();
			receiver.recv().ok();
			drop(network);
		});
		ready_receiver.recv().unwrap();

		// SAFETY: The handler is a function that remains valid until the process exits.
		unsafe { libc::atexit(stop_network) };

		Mutex::new(Some(Network { sender, thread }))
	});
	let index = Index::new(options).unwrap();
	let result = AssertUnwindSafe(test(&index)).catch_unwind().await;
	crate::run(&index.database, async |txn| {
		let (begin, end) = index.subspace.range();
		txn.clear_range(&begin, &end);
		Ok(ControlFlow::Break(()))
	})
	.await
	.unwrap();
	if let Err(error) = result {
		std::panic::resume_unwind(error);
	}
}

pub(crate) fn directory(children: &[(&str, tg::object::Id)]) -> tangram_index::object::put::Arg {
	let entries = children
		.iter()
		.map(|(name, id)| ((*name).to_owned(), id.to_string()))
		.collect::<BTreeMap<_, _>>();
	let data: tg::directory::Data =
		serde_json::from_value(serde_json::json!({ "entries": entries })).unwrap();
	let bytes = data.serialize().unwrap();
	let id = tg::object::Id::new(tg::object::Kind::Directory, &bytes);
	let metadata = tg::object::Metadata {
		node: tg::object::metadata::Node {
			size: bytes.len() as u64,
			solvable: false,
			solved: true,
		},
		subtree: tg::object::metadata::Subtree::default(),
	};
	tangram_index::object::put::Arg {
		account: None,
		cached: false,
		checkout: None,
		children: children.iter().map(|(_, id)| id.clone()).collect(),
		id,
		metadata,
		permissions: Vec::new(),
		put: [1; 16],
		storage: tg::object::storage::Set::NODE,
		time_to_touch: std::time::Duration::ZERO,
		touched_at: 0,
	}
}

pub(crate) async fn put(index: &Index, objects: Vec<tangram_index::object::put::Arg>) {
	let writes = objects
		.into_iter()
		.map(|arg| tangram_index::Write::PutObject(Box::new(arg)))
		.collect();
	let arg = tangram_index::write::Arg { writes };
	index.write(arg).await.unwrap().unwrap();
}

/// Stop the network when the process exits, so that its thread does not run while the `FoundationDB` client's static state is destroyed.
extern "C" fn stop_network() {
	let Some(network) = NETWORK
		.get()
		.and_then(|network| network.lock().unwrap().take())
	else {
		return;
	};
	network.sender.send(()).ok();
	network.thread.join().ok();
}
