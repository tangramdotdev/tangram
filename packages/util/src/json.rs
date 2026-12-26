use {
	deser::{
		Deserialize, Error, Serialize,
		adapters::As,
		de::{DeserializeDriver, DeserializeOwned},
		ser::SerializeDriver,
	},
	deser_serde::Serde,
	serde_json::Value,
};

pub fn from_slice_strict<'de, T: Deserialize<'de>>(bytes: &'de [u8]) -> Result<T, Error> {
	strict_config().from_slice(bytes)
}

pub fn from_str_strict<'de, T: Deserialize<'de>>(value: &'de str) -> Result<T, Error> {
	strict_config().from_str(value)
}

#[must_use]
pub fn strict_config() -> &'static deser_json::DeserializerConfig {
	static CONFIG: std::sync::LazyLock<deser_json::DeserializerConfig> =
		std::sync::LazyLock::new(|| {
			deser_json::DeserializerConfig::builder()
				.context(deser::Context::with(deser::de::UnknownFields::Error))
				.build()
		});
	&CONFIG
}

pub fn to_vec<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>, Error> {
	let mut bytes = Vec::new();
	deser_json::to_writer(&mut bytes, value)?;
	Ok(bytes)
}

pub fn to_string_pretty<T: Serialize + ?Sized>(value: &T) -> Result<String, Error> {
	deser_json::SerializerConfig::builder()
		.pretty(deser_json::Indent::Spaces(2))
		.build()
		.to_string(value)
}

pub fn to_value(value: &(impl Serialize + ?Sized)) -> Result<Value, Error> {
	transcode::<As<Value, Serde>>(&value).map(As::into_inner)
}

pub fn from_value<T: DeserializeOwned>(value: Value) -> Result<T, Error> {
	transcode(&As::<_, Serde>::new(value))
}

fn transcode<T: DeserializeOwned>(value: &impl Serialize) -> Result<T, Error> {
	let mut output = None;
	let mut driver = DeserializeDriver::new(&mut output);

	SerializeDriver::new(value).drive(|event, _| driver.emit(event))?;
	drop(driver);
	output.ok_or_else(|| Error::new(deser::ErrorKind::InvalidValue, "expected a value"))
}
