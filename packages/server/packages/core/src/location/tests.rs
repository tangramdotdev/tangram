use {
	super::await_first_found_or_failed_in_order,
	futures::{FutureExt as _, future},
	tangram_client::prelude::*,
};

#[derive(Clone, Copy, Debug)]
enum Location {
	Failed(&'static str),
	Found(&'static str),
	NotFound,
	Pending,
}

#[test]
fn the_first_location_that_finds_the_item_or_fails_decides() {
	use Location::{Failed, Found, NotFound, Pending};
	let cases: &[(&[Location], Option<Result<Option<&str>, &str>>)] = &[
		(&[], Some(Ok(None))),
		(&[NotFound, NotFound, NotFound], Some(Ok(None))),
		(
			&[Found("local"), Found("a"), Found("b")],
			Some(Ok(Some("local"))),
		),
		(
			&[Found("local"), Failed("a"), Failed("b")],
			Some(Ok(Some("local"))),
		),
		(&[Found("local"), Pending, Pending], Some(Ok(Some("local")))),
		(
			&[Failed("local"), Found("a"), Found("b")],
			Some(Err("local")),
		),
		(&[Failed("local"), Pending, Pending], Some(Err("local"))),
		(&[NotFound, Found("a"), Found("b")], Some(Ok(Some("a")))),
		(&[NotFound, Found("a"), Failed("b")], Some(Ok(Some("a")))),
		(&[NotFound, Found("a"), Pending], Some(Ok(Some("a")))),
		(&[NotFound, Failed("a"), Found("b")], Some(Err("a"))),
		(&[NotFound, Failed("a"), Failed("b")], Some(Err("a"))),
		(&[NotFound, Failed("a"), Pending], Some(Err("a"))),
		(&[NotFound, NotFound, Found("b")], Some(Ok(Some("b")))),
		(&[NotFound, NotFound, Failed("b")], Some(Err("b"))),
		(&[Pending, Found("a"), Found("b")], None),
		(&[Pending, Failed("a"), Failed("b")], None),
		(&[NotFound, Pending, Found("b")], None),
		(&[NotFound, Pending, Failed("b")], None),
		(&[NotFound, NotFound, Pending], None),
	];
	for (locations, expected) in cases {
		let futures = locations.iter().map(|location| try_location(*location));
		let output = await_first_found_or_failed_in_order(futures)
			.now_or_never()
			.map(|result| result.map_err(|error| error.to_string()));
		let expected = expected.map(|result| result.map_err(ToOwned::to_owned));
		assert_eq!(output, expected, "{locations:?}");
	}
}

async fn try_location(location: Location) -> tg::Result<Option<&'static str>> {
	match location {
		Location::Failed(name) => Err(tg::error!("{name}")),
		Location::Found(name) => Ok(Some(name)),
		Location::NotFound => Ok(None),
		Location::Pending => future::pending().await,
	}
}
