use {
	bytes::Bytes,
	tangram_database::{
		Value,
		value::{Deser, Deserialize as _, Json, Serialize as _},
	},
};

#[test]
fn scalar_values() {
	assert_eq!(Deser(true).serialize().unwrap(), Value::Integer(1));
	assert!(*Deser::<bool>::deserialize(Value::Integer(1)).unwrap());
	assert!(!*Deser::<bool>::deserialize(Value::Integer(0)).unwrap());
	assert_eq!(
		*Deser::<Option<bool>>::deserialize(Value::Null).unwrap(),
		None
	);
	assert_eq!(*Deser::<i64>::deserialize(Value::Integer(42)).unwrap(), 42);
	assert!(Deser(u64::MAX).serialize().is_err());
	assert!(Deser(vec![1, 2]).serialize().is_err());
	let bytes = Bytes::from_static(b"blob");
	let value = Deser(bytes.clone()).serialize().unwrap();
	assert_eq!(Deser::<Bytes>::deserialize(value).unwrap().0, bytes);
}

#[test]
fn json_text() {
	let data = Json(vec![1, 2]);
	let value = data.serialize().unwrap();
	assert_eq!(value, Value::Text("[1,2]".to_owned()));
	assert_eq!(Json::<Vec<i32>>::deserialize(value).unwrap().0, data.0);
	let encoded = deser_json::to_string(&data).unwrap();
	assert_eq!(encoded, r#""[1,2]""#);
	assert_eq!(
		deser_json::from_str::<Json<Vec<i32>>>(&encoded).unwrap().0,
		data.0
	);
}
