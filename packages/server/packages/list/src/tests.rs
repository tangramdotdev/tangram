use {super::*, tangram_http::request::builder::Ext as _};

#[tokio::test]
async fn request_arg_preserves_location_and_pagination() {
	let location = tg::Location::Remote(tg::location::Remote {
		name: "remote".into(),
		region: Some("region".into()),
	});
	for length in [1, tangram_http::body::arg::THRESHOLD] {
		let cursor = "x".repeat(length);
		let value = tg::list::Arg {
			cached: true,
			cursor: Some(cursor.clone()),
			groups: false,
			limit: Some(7),
			location: Some(location.clone().into()),
			node: None,
			organizations: false,
			recursive: true,
			reverse: true,
			secrets: true,
			tags: false,
			time_to_live: tg::remote::cache::TimeToLive::Infinite,
			users: false,
		};
		let mut request = http::Request::builder()
			.uri("/list/node")
			.arg(&value, BoxBody::empty())
			.unwrap()
			.unwrap();
		request
			.extensions_mut()
			.insert(tangram_http::body::arg::MaxLength::default());
		let (arg, _) = request.arg::<tg::list::Arg>().await.unwrap();
		let arg = arg.unwrap();
		assert!(arg.cached);
		assert!(!arg.groups);
		assert_eq!(arg.limit, Some(7));
		assert_eq!(arg.location, Some(location.clone().into()));
		assert_eq!(arg.cursor, Some(cursor));
		assert!(!arg.organizations);
		assert!(arg.recursive);
		assert!(arg.reverse);
		assert!(!arg.tags);
		assert_eq!(arg.time_to_live, tg::remote::cache::TimeToLive::Infinite);
		assert!(!arg.users);
	}
}

// The merged page orders the items by version, keeps the first page's item for each specifier, and continues when a page has more items.
#[test]
fn merge_pages_orders_by_version_and_keeps_the_first_item() {
	for reverse in [false, true] {
		let local = item("1");
		let local_id = local.id().clone();
		let local = Page {
			items: vec![item("10"), local],
			next: None,
		};
		let remote = Page {
			items: vec![item("2"), item("1"), item("01")],
			next: None,
		};
		let page = merge_pages(vec![local, remote], 10, reverse);
		let specifiers = page
			.items
			.iter()
			.map(|item| item.specifier().to_string())
			.collect::<Vec<_>>();
		let mut expected = vec!["01", "1", "2", "10"];
		if reverse {
			expected.reverse();
		}
		assert_eq!(specifiers, expected);
		let one = page
			.items
			.iter()
			.find(|item| item.specifier().to_string() == "1")
			.unwrap();
		assert_eq!(one.id(), &local_id);
		assert!(page.next.is_none());
	}
	let more = Page {
		items: vec![item("1"), item("2")],
		next: Some(Vec::new()),
	};
	let page = merge_pages(vec![more], 1, false);
	assert_eq!(page.items.len(), 1);
	assert_eq!(page.next, Some(page.items[0].specifier().key()));
}

fn item(specifier: &str) -> tg::list::Item {
	let id = tg::tag::Id::new();
	let name = specifier.to_owned();
	let specifier = specifier.parse().unwrap();
	let target = tg::Either::Left(tg::file::Id::new(name.as_bytes()).into());
	let target = Some(target);
	tg::list::Item {
		id: id.into(),
		location: None,
		parent: None,
		specifier,
		target,
	}
}
