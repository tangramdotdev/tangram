use {
	serde_with::{DisplayFromStr, serde_as},
	tangram_util::serde::is_default,
};

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Debug {
	#[deser(as = Option<deser::adapters::DisplayFromStr>)]
	#[serde_as(as = "Option<DisplayFromStr>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(
		id = 0,
		default,
		serialize_with = "serialize_addr",
		deserialize_with = "deserialize_addr"
	)]
	pub addr: Option<std::net::SocketAddr>,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "is_default")]
	pub mode: Mode,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	Eq,
	PartialEq,
	derive_more::Display,
	derive_more::FromStr,
	deser::Deserialize,
	deser::Serialize,
	serde_with::DeserializeFromStr,
	serde_with::SerializeDisplay,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(as = deser::adapters::DisplayFromStr)]
#[display(rename_all = "snake_case")]
#[from_str(rename_all = "snake_case")]
pub enum Mode {
	#[default]
	#[tangram_serialize(id = 0)]
	Normal,

	#[tangram_serialize(id = 1)]
	Break,

	#[tangram_serialize(id = 2)]
	Wait,
}

#[expect(clippy::ref_option)]
fn serialize_addr(
	value: &Option<std::net::SocketAddr>,
	serializer: &mut tangram_serialize::Serializer<'_>,
) -> std::io::Result<()> {
	let value = value.map(|value| value.to_string());
	serializer.serialize(&value)
}

fn deserialize_addr(
	deserializer: &mut tangram_serialize::Deserializer<'_>,
) -> std::io::Result<Option<std::net::SocketAddr>> {
	deserializer
		.deserialize::<Option<String>>()?
		.map(|value| value.parse().map_err(std::io::Error::other))
		.transpose()
}
