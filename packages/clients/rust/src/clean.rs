use {
	crate::prelude::*,
	futures::{Stream, StreamExt as _},
	tangram_http::request::builder::Ext as _,
};

pub const TANGRAM_CONTENT_TYPE: &str = "application/vnd.tangram.clean";

#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Output {
	#[tangram_serialize(id = 3)]
	pub checkouts: Summary,

	/// The objects deleted from the cache and the size of their payloads.
	#[tangram_serialize(id = 5)]
	pub objects: Summary,

	#[tangram_serialize(id = 6)]
	pub processes: u64,

	/// The number of cached remote responses cleared.
	#[tangram_serialize(id = 0)]
	pub responses: u64,

	#[tangram_serialize(id = 7)]
	pub sandboxes: u64,
}

#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Summary {
	#[tangram_serialize(id = 0)]
	pub bytes: u64,

	#[tangram_serialize(id = 1)]
	pub count: u64,
}

impl tg::Session {
	pub async fn clean(
		&self,
	) -> tg::Result<
		impl Stream<Item = tg::Result<tg::progress::Event<tg::clean::Output>>> + Send + 'static + use<>,
	> {
		let method = http::Method::POST;
		let uri = "/clean";
		let request = http::request::Builder::default()
			.method(method)
			.uri(uri)
			.header(http::header::ACCEPT, TANGRAM_CONTENT_TYPE)
			.empty()
			.unwrap();
		let response = self
			.send(request)
			.await
			.map_err(|error| tg::error!(!error, "failed to send the request"))?;
		if !response.status().is_success() {
			return Err(crate::http::response_error(response).await);
		}
		let stream = self
			.response_stream(response, TANGRAM_CONTENT_TYPE)?
			.map(tangram_futures::retry::once);
		Ok(stream)
	}
}
