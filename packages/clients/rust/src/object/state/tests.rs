use {super::State, crate::prelude::*, std::sync::Arc};

#[test]
fn decoded_children_share_ancestors() {
	let root = tg::Blob::from("root").id();
	let branch = tg::Blob::from("branch").id();
	let leaf = tg::Blob::from("leaf").id();
	let state = State::with_id(root.clone());
	let object = state
		.decode(root.clone().into(), data(branch.clone()))
		.unwrap();
	let children = object.children();
	let left = children[0].state();
	let right = children[1].state();
	assert!(Arc::ptr_eq(
		left.0.read().unwrap().ancestor.as_ref().unwrap(),
		right.0.read().unwrap().ancestor.as_ref().unwrap()
	));

	let object = left
		.decode(branch.clone().into(), data(leaf.clone()))
		.unwrap();
	let child = object.children()[0].state();
	assert_eq!(
		child.ancestors(),
		vec![tg::object::Id::from(root), branch.into()]
	);
	assert_eq!(
		State::with_id(leaf).ancestors(),
		Vec::<tg::object::Id>::new()
	);
}

fn data(blob: tg::blob::Id) -> tg::object::Data {
	let child = tg::blob::data::Child { blob, length: 1 };
	let branch = tg::blob::data::Branch {
		children: vec![child; 2],
	};
	tg::blob::Data::Branch(branch).into()
}
