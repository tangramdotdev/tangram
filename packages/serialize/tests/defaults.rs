use tangram_serialize::{Deserialize, Serialize, from_slice, to_vec};

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Record<T = String> {
	#[tangram_serialize(id = 0)]
	value: T,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
enum Choice<T = String> {
	#[tangram_serialize(id = 0)]
	Value(T),
}

#[test]
fn derive_with_default_type_parameters() {
	let record = Record {
		value: String::from("hello"),
	};
	let bytes = to_vec(&record).unwrap();
	assert_eq!(from_slice::<Record>(&bytes).unwrap(), record);

	let choice = Choice::Value(42_u64);
	let bytes = to_vec(&choice).unwrap();
	assert_eq!(from_slice::<Choice<u64>>(&bytes).unwrap(), choice);
}
