use {super::super::Stream, crate::prelude::*};

#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Arg {
	/// The ID of the `Open` request whose read this write carries.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Option::is_none")]
	pub id: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::location::Arg>,

	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[deser(as = deser::adapters::Separated<',', deser::adapters::DisplayFromStr>)]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "Vec::is_empty")]
	pub streams: Vec<Stream>,
}
