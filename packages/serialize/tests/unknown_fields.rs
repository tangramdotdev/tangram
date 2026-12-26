use {
	std::io::ErrorKind,
	tangram_serialize::{
		Context, Deserialize, Serialize, from_slice, from_slice_with_context, to_vec,
	},
};

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Record<T> {
	#[tangram_serialize(id = 1)]
	value: T,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[tangram_serialize(deny_unknown_fields)]
struct Strict<T> {
	#[tangram_serialize(id = 1)]
	value: T,
}

#[derive(Serialize)]
struct Extended {
	#[tangram_serialize(id = 0)]
	extra: Vec<String>,

	#[tangram_serialize(id = 1)]
	value: bool,
}

#[test]
fn annotation_is_local() {
	let extended = Extended {
		extra: vec![String::from("extra")],
		value: true,
	};
	let bytes = to_vec(&extended).unwrap();
	let error = from_slice::<Strict<bool>>(&bytes).unwrap_err();
	assert_eq!(error.kind(), ErrorKind::InvalidData);
	assert_eq!(error.to_string(), "unknown field ID 0 in Strict");

	let outer = Strict { value: extended };
	let bytes = to_vec(&outer).unwrap();
	let value = from_slice::<Strict<Record<bool>>>(&bytes).unwrap();
	assert!(value.value.value);
}

#[test]
fn context_builder_defaults_to_permissive() {
	let context = Context::builder().build();
	assert!(!context.deny_unknown_fields());
}

#[test]
fn context_applies_to_nested_structs() {
	let extended = Extended {
		extra: vec![String::from("extra")],
		value: true,
	};
	let outer = Record {
		value: vec![extended],
	};
	let bytes = to_vec(&outer).unwrap();
	let value = from_slice::<Record<Vec<Record<bool>>>>(&bytes).unwrap();
	assert!(value.value[0].value);

	let context = Context::builder().deny_unknown_fields(true).build();
	let error = from_slice_with_context::<Record<Vec<Record<bool>>>>(&bytes, context).unwrap_err();
	assert_eq!(error.kind(), ErrorKind::InvalidData);
	assert_eq!(error.to_string(), "unknown field ID 0 in Record");

	let bytes = to_vec(&value).unwrap();
	let decoded = from_slice_with_context::<Record<Vec<Record<bool>>>>(&bytes, context).unwrap();
	assert_eq!(decoded, value);
}

#[test]
fn scoped_context_is_restored_after_an_error() {
	let extended = Extended {
		extra: vec![],
		value: true,
	};
	let bytes = to_vec(&extended).unwrap();
	let mut deserializer = tangram_serialize::Deserializer::new(&bytes);
	let strict = Context::builder().deny_unknown_fields(true).build();
	let error = deserializer
		.deserialize_with_context::<Record<bool>>(strict)
		.unwrap_err();
	assert_eq!(error.kind(), ErrorKind::InvalidData);
	deserializer.seek(0).unwrap();
	assert!(deserializer.deserialize::<Record<bool>>().unwrap().value);
}
