use {
	super::{Kind, Output, Paths},
	tangram_client::prelude::*,
};

#[test]
fn a_depth_cutoff_does_not_rule_out_a_shorter_path() {
	let file = tg::Id::from(tg::file::Id::new(b"file"));
	let mut directories = [
		tg::Id::from(tg::directory::Id::new(b"one")),
		tg::Id::from(tg::directory::Id::new(b"two")),
	];
	directories.sort();
	let [first, shared] = directories;
	let process = tg::Id::from(tg::process::Id::new());
	let mut paths = Paths::new(&file, &[], Some(Kind::Process), None, 4)
		.unwrap()
		.max_depth(2);

	// The longer path reaches the depth limit at the shared directory.
	paths
		.advance(vec![Output::Ids {
			ids: vec![first],
			next: None,
		}])
		.unwrap();
	paths
		.advance(vec![Output::Ids {
			ids: vec![shared.clone()],
			next: None,
		}])
		.unwrap();
	paths.advance(Vec::new()).unwrap();
	paths.advance(Vec::new()).unwrap();

	// Visiting the shared directory directly leaves one more step to reach the process.
	paths
		.advance(vec![Output::Ids {
			ids: vec![shared.clone()],
			next: None,
		}])
		.unwrap();
	paths
		.advance(vec![Output::Ids {
			ids: vec![process.clone()],
			next: None,
		}])
		.unwrap();
	let expected = vec![process, shared];
	assert_eq!(paths.path.as_ref(), Some(&expected));
	assert_eq!(paths.into_cursor(), Some(expected));
}
