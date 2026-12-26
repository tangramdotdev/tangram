use {super::Output, crate::prelude::*, bytes::Bytes};

#[test]
fn binary_round_trip_preserves_buffers() {
	let bytes = Bytes::from(vec![42; 1024 * 1024]);
	let output = output(bytes.clone());
	let expected = output.clone();
	let [header, payload] = output.serialize().unwrap();
	assert_eq!(payload.as_ptr(), bytes.as_ptr());
	assert_eq!(payload, bytes);

	let response = Bytes::from([header.as_ref(), payload.as_ref()].concat());
	let payload = response.slice(header.len()..);
	let output = Output::deserialize(response).unwrap();
	assert_eq!(output.bytes.as_ptr(), payload.as_ptr());
	assert_eq!(output.bytes, expected.bytes);
	assert_eq!(output.availability, expected.availability);
	assert_eq!(output.metadata, expected.metadata);
	assert_eq!(output.permissions, expected.permissions);
}

#[test]
fn binary_round_trip_accepts_empty_payload() {
	let [header, payload] = output(Bytes::new()).serialize().unwrap();
	assert!(payload.is_empty());
	let output = Output::deserialize(header).unwrap();
	assert!(output.bytes.is_empty());
}

#[test]
fn binary_rejects_incomplete_headers_and_incorrect_payload_sizes() {
	let [header, payload] = output(Bytes::from_static(b"object")).serialize().unwrap();
	for len in 0..header.len() {
		assert!(Output::deserialize(header.slice(..len)).is_err());
	}
	let response = Bytes::from([header.as_ref(), payload.as_ref()].concat());
	assert!(Output::deserialize(response.slice(..response.len() - 1)).is_err());
	let response = Bytes::from([response.as_ref(), &[0]].concat());
	assert!(Output::deserialize(response).is_err());
}

#[test]
fn json_round_trip_preserves_bytes_and_metadata() {
	let expected = output(Bytes::from_static(&[0, 255]));
	let json = tangram_util::json::to_value(&expected).unwrap();
	assert_eq!(json["bytes"], "AP8=");
	let output: Output = tangram_util::json::from_value(json).unwrap();
	assert_eq!(output.bytes, expected.bytes);
	assert_eq!(output.availability, expected.availability);
	assert_eq!(output.metadata, expected.metadata);
	assert_eq!(output.permissions, expected.permissions);
}

fn output(bytes: Bytes) -> Output {
	let availability = tg::object::Availability { subtree: true };
	Output {
		availability: Some(availability),
		bytes,
		metadata: Some(tg::object::Metadata::default()),
		permissions: tg::authorization::permission::object::Set::SUBTREE,
	}
}
