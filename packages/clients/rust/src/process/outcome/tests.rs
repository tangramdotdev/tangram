use crate::prelude::*;

#[test]
fn process_ancestors() {
	let id = tg::process::Id::new();
	let error = tg::error::Id::new(b"failure");
	let directory = tg::directory::Id::new(b"result");
	let output = tg::value::Data::Array(vec![tg::value::Data::Object(directory.into())]);
	let data = tg::process::outcome::Data {
		checksum: None,
		error: Some(tg::Either::Right(error)),
		exit: 1,
		output: Some(output.clone()),
	};
	let outcome = tg::process::Outcome::try_from_data_with_process(data, &id).unwrap();
	let ancestors = vec![tg::Id::from(id)];
	assert_eq!(
		outcome.error.as_ref().unwrap().state().ancestors(),
		ancestors
	);
	let objects = outcome.output.as_ref().unwrap().objects();
	assert_eq!(objects[0].state().ancestors(), ancestors);
	assert_eq!(outcome.to_data().output, Some(output));
}
