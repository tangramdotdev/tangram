use {super::State, bytes::Bytes, std::rc::Rc, tangram_client::prelude::*, tangram_v8::Deser};

pub fn base64_decode(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	args: (String,),
) -> tg::Result<Bytes> {
	let (value,) = args;
	let bytes = data_encoding::BASE64
		.decode(value.as_bytes())
		.map_err(|error| tg::error!(!error, "failed to decode the bytes"))?;
	Ok(bytes.into())
}

pub fn base64_encode(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	args: (Bytes,),
) -> tg::Result<String> {
	let (value,) = args;
	let encoded = data_encoding::BASE64.encode(&value);
	Ok(encoded)
}

pub fn hex_decode(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	args: (String,),
) -> tg::Result<Bytes> {
	let (string,) = args;
	let bytes = data_encoding::HEXLOWER
		.decode(string.as_bytes())
		.map_err(|error| tg::error!(!error, "failed to decode the string as hex"))?;
	Ok(bytes.into())
}

pub fn hex_encode(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	args: (Bytes,),
) -> tg::Result<String> {
	let (bytes,) = args;
	let hex = data_encoding::HEXLOWER.encode(&bytes);
	Ok(hex)
}

pub fn json_decode(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	args: (String,),
) -> tg::Result<Deser<deser::de::Recording>> {
	let (json,) = args;
	let value = deser_json::from_str(&json)
		.map_err(|error| tg::error!(!error, "failed to decode the string as json"))?;
	Ok(Deser(value))
}

// Keep JSON object keys sorted at every level.
pub fn json_encode(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	args: (Deser<deser::adapters::As<serde_json::Value, deser_serde::Serde>>,),
) -> tg::Result<String> {
	let (Deser(value),) = args;
	let json = deser_json::to_string(&value)
		.map_err(|error| tg::error!(!error, "failed to encode the value"))?;
	Ok(json)
}

pub fn toml_decode(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	args: (String,),
) -> tg::Result<Deser<deser::de::Recording>> {
	let (toml,) = args;
	let value = deser_toml::from_str(&toml)
		.map_err(|error| tg::error!(!error, "failed to decode the string as toml"))?;
	Ok(Deser(value))
}

pub fn toml_encode(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	args: (Deser<deser::de::Recording>,),
) -> tg::Result<String> {
	let (Deser(value),) = args;
	let toml = deser_toml::to_string(&value)
		.map_err(|error| tg::error!(!error, "failed to encode the value"))?;
	Ok(toml)
}

pub fn utf8_decode(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	args: (Bytes,),
) -> tg::Result<String> {
	let (bytes,) = args;
	let string = String::from_utf8(bytes.into())
		.map_err(|error| tg::error!(!error, "failed to decode the bytes as UTF-8"))?;
	Ok(string)
}

pub fn utf8_encode(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	args: (String,),
) -> tg::Result<Bytes> {
	let (string,) = args;
	let bytes = string.into_bytes().into();
	Ok(bytes)
}

pub fn yaml_decode(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	args: (String,),
) -> tg::Result<Deser<deser::de::Recording>> {
	let (yaml,) = args;
	let value = deser_yaml::from_str(&yaml)
		.map_err(|error| tg::error!(!error, "failed to decode the string as yaml"))?;
	Ok(Deser(value))
}

pub fn yaml_encode(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	args: (Deser<deser::de::Recording>,),
) -> tg::Result<String> {
	let (Deser(value),) = args;
	let yaml = deser_yaml::to_string(&value)
		.map_err(|error| tg::error!(!error, "failed to encode the value"))?;
	Ok(yaml)
}
