use tangram_client::prelude::*;

#[test]
fn capture_entries_stay_bounded() {
	// Create the roots.
	let roots = Vec::from_fn(513, |index| {
		let id = tg::Id::from(tg::blob::Id::new(format!("blob {index}").as_bytes()));
		tg::node::Arg::with_node(id)
	});

	// Enqueue the capture and check the size of each entry.
	let principal = tg::Principal::Process(tg::process::Id::new());
	let resource = tg::Id::from(tg::process::Id::new());
	let args = super::enqueue_capture_args(principal, resource, None, roots, 64).unwrap();
	assert_eq!(args.len(), 9);
	let mut count = 0;
	for arg in args {
		count += arg.roots.len();
		let size = tangram_serialize::to_vec(&arg).unwrap().len();
		assert!(size < 10_000, "a capture entry is {size} bytes");
	}
	assert_eq!(count, 513);
}

#[test]
fn capture_preserves_distinct_paths_to_the_same_root() {
	let id = tg::Id::from(tg::blob::Id::new(b"blob"));
	let ancestors = vec![tg::Id::from(tg::directory::Id::new(b"directory"))];
	let bare = tg::node::Arg::with_node(id.clone());
	let hinted = tg::node::Arg::new(id, ancestors);
	let roots = vec![bare, hinted];
	let principal = tg::Principal::Process(tg::process::Id::new());
	let resource = tg::Id::from(tg::process::Id::new());
	let args = super::enqueue_capture_args(principal, resource, None, roots.clone(), 2).unwrap();
	assert_eq!(args.len(), 1);
	let mut decoded = Vec::new();
	for arg in args {
		let bytes = tangram_serialize::to_vec(&arg).unwrap();
		let entry: tangram_index::capture::enqueue::Arg =
			tangram_serialize::from_slice(&bytes).unwrap();
		decoded.extend(entry.roots);
	}
	assert_eq!(decoded, roots);
}

#[test]
fn capture_entries_split_long_paths() {
	let ancestors = vec![tg::Id::from(tg::directory::Id::new(b"directory")); 64];
	let roots = vec![tg::node::Arg::new(tg::Id::from(tg::blob::Id::new(b"blob")), ancestors); 128];
	let args = super::enqueue_capture_args(
		tg::Principal::Process(tg::process::Id::new()),
		tg::process::Id::new().into(),
		None,
		roots,
		128,
	)
	.unwrap();
	assert!(args.len() > 1);
	assert_eq!(args.iter().map(|arg| arg.roots.len()).sum::<usize>(), 128);
	for arg in args {
		assert!(tangram_serialize::to_vec(&arg).unwrap().len() <= 100_000);
	}
}

#[test]
fn captures_check_each_process_pair_once() {
	let parent = tg::process::Id::new();
	let child = tg::process::Id::new();
	let root = tg::Id::from(tg::blob::Id::new(b"blob"));
	let delegations = vec![
		tangram_index::delegation::put::Arg {
			expires_at: 1,
			resource: root.clone(),
			source: tg::authorization::Subject::Process(parent.clone()),
			subject: tg::authorization::Subject::Process(child.clone()),
			version: None,
		};
		41
	];
	let enqueues = super::enqueue_capture_args(
		tg::Principal::Process(parent.clone()),
		child.clone().into(),
		None,
		vec![tg::node::Arg::with_node(root); 41],
		64,
	)
	.unwrap();
	assert_eq!(enqueues.len(), 1);
	let captures = tangram_index::capture::Captures {
		delegations,
		enqueues,
		permissions: vec![],
	};
	assert_eq!(
		captures.process_grants(),
		std::collections::BTreeSet::from([(parent, child)])
	);
}
