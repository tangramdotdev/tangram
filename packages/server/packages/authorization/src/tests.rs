use tangram_client::prelude::*;

#[test]
fn capture_entries_stay_bounded_when_roots_carry_sync_tokens() {
	// Create a token with a subject for each root, as a finished process's outputs do.
	let key = tg::authorization::Secret::generate(0, tg::authorization::Algorithm::Blake3);
	let sync = tg::sync::Id::new();

	// Create the roots.
	let roots = Vec::from_fn(513, |index| {
		let id = tg::Id::from(tg::blob::Id::new(format!("blob {index}").as_bytes()));
		let body = tg::authorization::Body {
			expires_at: i64::MAX,
			permissions: vec![tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Subtree,
			)],
			resource: id.clone(),
			root: None,
			subject: Some(tg::authorization::Subject::Root),
			sync: Some(sync.clone()),
		};
		let token = tg::authorization::Token::sign(body, &key).unwrap();
		let mut root = tg::Referent::with_node(id);
		root.options.tokens = tg::authorization::Tokens::with_authorization([token]);
		root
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
