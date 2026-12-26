use tangram_client::prelude::*;

pub mod read;
pub mod write;

#[derive(Clone, Debug, Default, deser::Deserialize, deser::Serialize)]
pub struct Arg {
	#[deser(as = deser::adapters::Separated<',', deser::adapters::DisplayFromStr>)]
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	pub streams: Vec<tg::process::stdio::Stream>,
}
