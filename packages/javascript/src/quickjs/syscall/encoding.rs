use {
	super::Result, crate::quickjs::types::Uint8Array, tangram_client::prelude::*,
	tangram_quickjs::Deser,
};

pub fn base64_decode(value: String) -> Result<Uint8Array> {
	let result = (|| {
		let bytes = data_encoding::BASE64
			.decode(value.as_bytes())
			.map_err(|error| tg::error!(!error, "failed to decode the bytes"))?;
		Ok(Uint8Array::from(bytes))
	})();
	Result(result)
}

pub fn base64_encode(value: Uint8Array) -> String {
	data_encoding::BASE64.encode(&value.0)
}

pub fn hex_decode(value: String) -> Result<Uint8Array> {
	let result = (|| {
		let bytes = data_encoding::HEXLOWER
			.decode(value.as_bytes())
			.map_err(|error| tg::error!(!error, "failed to decode the string as hex"))?;
		Ok(Uint8Array::from(bytes))
	})();
	Result(result)
}

pub fn hex_encode(value: Uint8Array) -> String {
	data_encoding::HEXLOWER.encode(&value.0)
}

pub fn json_decode(value: String) -> Result<Deser<deser::de::Recording>> {
	let result = (|| {
		let value: deser::de::Recording = deser_json::from_str(&value)
			.map_err(|error| tg::error!(!error, "failed to decode the string as json"))?;
		Ok(value)
	})();
	Result(result.map(Deser))
}

// Keep JSON object keys sorted at every level.
pub fn json_encode(
	value: Deser<deser::adapters::As<serde_json::Value, deser_serde::Serde>>,
) -> Result<String> {
	let Deser(value) = value;
	let result = (|| {
		let string = deser_json::to_string(&value)
			.map_err(|error| tg::error!(!error, "failed to encode the value"))?;
		Ok(string)
	})();
	Result(result)
}

pub fn toml_decode(value: String) -> Result<Deser<deser::de::Recording>> {
	let result = (|| {
		let value: deser::de::Recording = deser_toml::from_str(&value)
			.map_err(|error| tg::error!(!error, "failed to decode the string as toml"))?;
		Ok(value)
	})();
	Result(result.map(Deser))
}

pub fn toml_encode(value: Deser<deser::de::Recording>) -> Result<String> {
	let Deser(value) = value;
	let result = (|| {
		let string = deser_toml::to_string(&value)
			.map_err(|error| tg::error!(!error, "failed to encode the value"))?;
		Ok(string)
	})();
	Result(result)
}

pub fn utf8_decode(value: Uint8Array) -> Result<String> {
	let result = (|| {
		let string = String::from_utf8(value.0.into())
			.map_err(|error| tg::error!(!error, "failed to decode the bytes as UTF-8"))?;
		Ok(string)
	})();
	Result(result)
}

pub fn utf8_encode(value: String) -> Uint8Array {
	Uint8Array::from(value.into_bytes())
}

pub fn yaml_decode(value: String) -> Result<Deser<deser::de::Recording>> {
	let result = (|| {
		let value: deser::de::Recording = deser_yaml::from_str(&value)
			.map_err(|error| tg::error!(!error, "failed to decode the string as yaml"))?;
		Ok(value)
	})();
	Result(result.map(Deser))
}

pub fn yaml_encode(value: Deser<deser::de::Recording>) -> Result<String> {
	let Deser(value) = value;
	let result = (|| {
		let string = deser_yaml::to_string(&value)
			.map_err(|error| tg::error!(!error, "failed to encode the value"))?;
		Ok(string)
	})();
	Result(result)
}
