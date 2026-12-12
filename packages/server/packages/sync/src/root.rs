use tangram_client::prelude::*;

// Normalize the session defaults before registering an object root.
pub(super) fn initial<T>(
	arg: &tg::sync::Arg,
	root: &tg::sync::Root<T>,
	id: tg::object::Id,
	principal: &tg::Principal,
	sequence: u64,
) -> tg::sync::PutRootMessage {
	let tg::Availability::Object(availability) = &root.availability else {
		unreachable!();
	};
	let mut tokens = root.tokens.clone();
	if root
		.principal
		.as_ref()
		.is_none_or(|value| value == principal)
	{
		tokens.inherit(&arg.root_tokens(&tg::Selector::Id(id.clone().into())));
	}

	tg::sync::PutRootMessage {
		availability: availability.clone(),
		id,
		kind: root.kind,
		principal: root.principal.clone().unwrap_or_else(|| principal.clone()),
		priority: root.priority,
		public: arg.public || root.public,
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
