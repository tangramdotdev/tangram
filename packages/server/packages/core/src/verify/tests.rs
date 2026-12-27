use {
	super::{Outcome, Output},
	tangram_client::prelude::*,
};

#[test]
fn exhaustion_is_indistinguishable_from_denial() {
	let permissions = tg::authorization::permission::Set::Object(
		tg::authorization::permission::object::Set::empty(),
	);
	let denied = Output {
		conditions: Vec::new(),
		expires_at: None,
		outcome: Outcome::Unsatisfied,
		permissions,
		storage: super::empty_storage(permissions),
	};
	let exhausted = Output {
		outcome: Outcome::Exhausted,
		..denied.clone()
	};
	let denied = denied.into_result().unwrap_err();
	let exhausted = exhausted.into_result().unwrap_err();
	assert_eq!(exhausted.kind(), denied.kind());
	assert_eq!(exhausted.message(), denied.message());
}

#[test]
fn verification_preserves_node_ancestors() {
	let id = tg::object::Id::from(tg::blob::Id::new(b"blob"));
	let parent = tg::Id::from(tg::directory::Id::new(b"directory"));
	let node = tg::node::Arg::new(id.clone(), vec![parent.clone()]);
	let arg = super::Arg::object_read(node);
	assert_eq!(arg.resource, tg::Selector::Id(id.into()));
	assert_eq!(arg.ancestors, [parent]);
}
