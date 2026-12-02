use {super::new_index, std::str::FromStr as _, tangram_client::prelude::*};

#[tokio::test]
async fn try_get_ancestors() {
	let (_dir, index) = new_index();
	let missing = tg::user::Id::new();
	assert!(
		index
			.try_get_ancestors(&missing.into())
			.await
			.unwrap()
			.is_none()
	);

	let organization = tg::organization::Id::new();
	let parent = tg::group::Id::new();
	let child = tg::group::Id::new();
	let arg = tangram_index::write::Arg {
		writes: vec![
			tangram_index::Write::PutOrganization(Box::new(
				tangram_index::organization::put::Arg {
					billing_ready: None,
					id: organization.clone(),
					specifier: tg::Specifier::from_str("organization").unwrap(),
				},
			)),
			tangram_index::Write::PutGroup(Box::new(tangram_index::group::put::Arg {
				groups: Vec::new(),
				id: parent.clone(),
				parent: Some(organization.clone().into()),
				permissions: Vec::new(),
				specifier: tg::Specifier::from_str("organization/parent").unwrap(),
			})),
			tangram_index::Write::PutGroup(Box::new(tangram_index::group::put::Arg {
				groups: Vec::new(),
				id: child.clone(),
				parent: Some(parent.clone().into()),
				permissions: Vec::new(),
				specifier: tg::Specifier::from_str("organization/parent/child").unwrap(),
			})),
		],
	};
	index.write(arg).await.unwrap().unwrap();

	let ancestors = index
		.try_get_ancestors(&child.clone().into())
		.await
		.unwrap()
		.unwrap();
	assert_eq!(
		ancestors,
		vec![child.into(), parent.into(), organization.into()]
	);
}
