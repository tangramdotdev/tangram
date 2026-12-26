use {bytes::Bytes, tangram_client::prelude::*};

pub mod read;
pub mod write;

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct Chunk {
	#[deser(as = deser::adapters::Base64)]
	pub bytes: Bytes,

	pub stream: tg::process::stdio::Stream,
}
