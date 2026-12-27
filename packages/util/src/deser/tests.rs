use {
	super::ObjectOrString,
	deser::{Atom, Event, Text, de::DeserializeDriver},
	tangram_either::Either,
};

#[derive(Debug, PartialEq, deser::Deserialize, deser::Serialize)]
struct Object {
	#[deser(as = deser::adapters::DisplayFromStr)]
	number: u64,
}

#[derive(Debug, PartialEq, deser::Deserialize, deser::Serialize)]
#[deser(as = deser::adapters::DisplayFromStr)]
struct Number(u64);

#[derive(Debug, PartialEq, deser::Deserialize, deser::Serialize)]
struct Outer {
	#[deser(as = Option<ObjectOrString>)]
	optional: Option<Either<Object, String>>,

	#[deser(as = ObjectOrString)]
	value: Either<Box<Object>, Number>,
}

impl std::fmt::Display for Number {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		self.0.fmt(f)
	}
}

impl std::str::FromStr for Number {
	type Err = std::num::ParseIntError;

	fn from_str(s: &str) -> Result<Self, Self::Err> {
		s.parse().map(Self)
	}
}

#[test]
fn object() {
	let json = r#"{"optional":{"number":"1"},"value":{"number":"2"}}"#;
	let value = deser_json::from_str::<Outer>(json).unwrap();
	let expected = Outer {
		optional: Some(Either::Left(Object { number: 1 })),
		value: Either::Left(Box::new(Object { number: 2 })),
	};
	assert_eq!(value, expected);
	assert_eq!(deser_json::to_string(&value).unwrap(), json);
}

#[test]
fn string() {
	let json = r#"{"optional":"a\nb","value":"2"}"#;
	let value = deser_json::from_str::<Outer>(json).unwrap();
	let expected = Outer {
		optional: Some(Either::Right("a\nb".to_owned())),
		value: Either::Right(Number(2)),
	};
	assert_eq!(value, expected);
	assert_eq!(deser_json::to_string(&value).unwrap(), json);
}

#[test]
fn query() {
	let mut value = None::<Outer>;
	let mut driver = DeserializeDriver::new(&mut value);
	driver.emit(Event::map_start()).unwrap();
	for text in ["optional", "a", "value", "2"] {
		let atom = Atom::Lexical(Text::borrowed(text));
		driver.emit(Event::from(atom)).unwrap();
	}
	driver.emit(Event::MapEnd).unwrap();
	drop(driver);
	let expected = Outer {
		optional: Some(Either::Right("a".to_owned())),
		value: Either::Right(Number(2)),
	};
	assert_eq!(value, Some(expected));
}

#[test]
fn null() {
	let value = deser_json::from_str::<Outer>(r#"{"optional":null,"value":"2"}"#).unwrap();
	assert_eq!(value.optional, None);
}

#[test]
fn invalid_object() {
	let error = deser_json::from_str::<Outer>(r#"{"value":{"number":"a"}}"#).unwrap_err();
	let expected = "InvalidValue: invalid value: invalid digit found in string at line 1 column 20";
	assert_eq!(error.to_string(), expected);
}

#[test]
fn invalid_string() {
	let error = deser_json::from_str::<Outer>(r#"{"value":"a"}"#).unwrap_err();
	let expected = "InvalidValue: invalid value: invalid digit found in string at line 1 column 10";
	assert_eq!(error.to_string(), expected);
}

#[test]
fn another_type() {
	for value in ["1", "true", "null", "[]"] {
		let error = deser_json::from_str::<Outer>(&format!(r#"{{"value":{value}}}"#)).unwrap_err();
		let error = error.to_string();
		assert!(error.contains("expected an object or a string"), "{error}");
	}
}
