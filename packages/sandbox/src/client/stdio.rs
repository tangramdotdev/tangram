use {serde_with::serde_as, tangram_client::prelude::*, tangram_util::serde::CommaSeparatedString};

pub mod read;
pub mod write;

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
pub struct Arg {
	#[deser(as = deser::adapters::Separated<',', deser::adapters::DisplayFromStr>)]
	#[serde_as(as = "CommaSeparatedString")]
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	pub streams: Vec<tg::process::stdio::Stream>,
}
