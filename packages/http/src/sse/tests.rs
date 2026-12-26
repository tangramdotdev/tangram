use {super::*, deser::Deserialize, futures::StreamExt as _};

#[derive(Deserialize)]
struct Case {
	events: Vec<deser_value::Value>,
	input: String,
}

#[tokio::test]
async fn shared_decoding_cases() {
	let cases: Vec<Case> = deser_json::from_str(include_str!("../../fixtures/sse.json")).unwrap();
	for case in cases {
		for capacity in [1, 2, 128] {
			let reader = tokio::io::BufReader::with_capacity(
				capacity,
				std::io::Cursor::new(case.input.as_bytes().to_vec()),
			);
			let events = decode(reader)
				.map(|event| {
					let event = event.unwrap();
					let mut value = deser_value::value!({"data": event.data});
					if let Some(name) = event.name {
						value["event"] = name.into();
					}
					if let Some(id) = event.id {
						value["id"] = id.into();
					}
					if let Some(retry) = event.retry {
						value["retry"] = retry.into();
					}
					value
				})
				.collect::<Vec<_>>()
				.await;
			assert_eq!(events, case.events, "{}", case.input);
		}
	}
}

#[tokio::test]
async fn only_requests_reject_unknown_json_fields() {
	use {
		crate::{body::Boxed, request::Ext as _, response::Ext as _},
		futures::TryStreamExt as _,
	};

	#[derive(Deserialize)]
	struct Data {
		id: u64,
	}

	let bytes = "event: ack\ndata: {\"id\":42,\"future\":true}\n\n";
	let request = http::Request::new(Boxed::with_bytes(bytes));
	let response = http::Response::new(Boxed::with_bytes(bytes));
	let input = request.sse();
	let output = response.sse();
	futures::pin_mut!(input, output);
	let event = input.try_next().await.unwrap().unwrap();
	assert_eq!(event.name(), Some("ack"));
	assert!(event.json::<Data>().is_err());
	let event = output.try_next().await.unwrap().unwrap();
	assert_eq!(event.name(), Some("ack"));
	assert_eq!(event.json::<Data>().unwrap().id, 42);
}
