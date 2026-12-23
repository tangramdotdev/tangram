use tangram_client::prelude::*;

#[test]
fn capture_entries_stay_bounded() {
	// Create the roots.
	let roots = Vec::from_fn(513, |index| {
		let id = tg::Id::from(tg::blob::Id::new(format!("blob {index}").as_bytes()));
		tg::Referent::with_node(id)
	});

	// Enqueue the capture and check the size of each entry.
	let principal = tg::Principal::Process(tg::process::Id::new());
	let resource = tg::Id::from(tg::process::Id::new());
	let args = super::enqueue_capture_args(principal, resource, None, roots);
	let mut count = 0;
	for arg in args {
		count += arg.roots.len();
		let size = tangram_serialize::to_vec(&arg).unwrap().len();
		assert!(size < 10_000, "a capture entry is {size} bytes");
	}
	assert_eq!(count, 513);
}
