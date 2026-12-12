use tangram_client::prelude::*;

// Normalize the session defaults before registering an object root.
pub(super) fn initial(
	arg: &tg::sync::Arg,
	id: tg::object::Id,
	principal: &tg::Principal,
	sequence: u64,
) -> tg::sync::PutRootMessage {
	let tokens = arg.root_tokens(&tg::Selector::Id(id.clone().into()));
	tg::sync::PutRootMessage {
		availability: tg::object::Availability { subtree: true },
		id,
		kind: None,
		principal: principal.clone(),
		priority: tg::sync::Priority::Normal,
		public: arg.public,
		sequence,
		tokens,
	}
}

pub(super) fn submitted(
	root: tangram_server_core::sync::Root,
	sequence: u64,
) -> tg::sync::PutRootMessage {
	tg::sync::PutRootMessage {
		availability: root.availability,
		id: root.node.node,
		kind: root.kind,
		principal: root.principal,
		priority: root.priority,
		public: root.public,
		sequence,
		tokens: root.node.options.tokens,
	}
}
