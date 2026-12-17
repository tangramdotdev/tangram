use {crate::prelude::*, std::collections::BTreeMap};

#[tokio::test]
async fn entries_do_not_inherit_the_directory_location() {
	let client = tg::Client::new(tg::Arg::default()).unwrap();
	let id = tg::file::Id::new(b"file");
	let child = tg::Artifact::with_id(id.into());
	let entries = BTreeMap::from([("child".to_owned(), child)]);
	let directory = tg::Directory::with_entries(entries);
	let location = tg::Location::Local(tg::location::Local::default());
	directory.state().set_location(Some(location.clone()));

	let entries = directory.entries_with_instance(&client).await.unwrap();
	assert!(entries["child"].state().location().is_none());
	assert_eq!(directory.state().location(), Some(location));
}
