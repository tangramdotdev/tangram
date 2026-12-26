use {
	crate::prelude::*,
	futures::{Stream, TryStreamExt as _, future},
	std::collections::BTreeSet,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
};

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
	/// Also wait for the capture queue to be empty, and for the index updates that the captures produce.
	#[deser(default, skip_serializing_if = std::ops::Not::not)]
	#[serde(default, skip_serializing_if = "std::ops::Not::not")]
	pub capture: bool,

	/// Also wait for the writes in the database to reach this region's index, which reads the database index queue from the primary.
	#[deser(default, skip_serializing_if = std::ops::Not::not)]
	#[serde(default, skip_serializing_if = "std::ops::Not::not")]
	pub database: bool,

	/// The update queues to wait for after the writes. Omit to wait for every queue or pass an empty set to wait only for writes.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub updates: Option<BTreeSet<Update>>,

	/// Also do everything that `capture` does, and aggregate usage for every hour before the server's current hour.
	#[deser(default, skip_serializing_if = std::ops::Not::not)]
	#[serde(default, skip_serializing_if = "std::ops::Not::not")]
	pub usage: bool,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Eq,
	Ord,
	PartialEq,
	PartialOrd,
	derive_more::Display,
	derive_more::FromStr,
	deser::Deserialize,
	deser::Serialize,
	serde_with::DeserializeFromStr,
	serde_with::SerializeDisplay,
)]
#[deser(as = deser::adapters::DisplayFromStr)]
#[display(rename_all = "snake_case")]
#[from_str(rename_all = "snake_case")]
pub enum Update {
	Permission,
	StorageAndMetadata,
	UsageAggregation,
	UsagePropagation,
}

impl Update {
	pub const ALL: [Self; 4] = [
		Self::Permission,
		Self::StorageAndMetadata,
		Self::UsageAggregation,
		Self::UsagePropagation,
	];
}

impl tg::Session {
	pub async fn index(
		&self,
		arg: tg::index::Arg,
	) -> tg::Result<impl Stream<Item = tg::Result<tg::progress::Event<()>>> + Send + 'static + use<>>
	{
		let method = http::Method::POST;
		let uri = "/index";
		let request = http::request::Builder::default()
			.method(method)
			.uri(uri)
			.header(http::header::ACCEPT, mime::TEXT_EVENT_STREAM.to_string())
			.header(
				http::header::CONTENT_TYPE,
				mime::APPLICATION_JSON.to_string(),
			)
			.json(arg)
			.map_err(|error| tg::error!(!error, "failed to serialize the arg"))?
			.unwrap();
		let response = self
			.send_with_retry(request)
			.await
			.map_err(|error| tg::error!(!error, "failed to send the request"))?;
		if !response.status().is_success() {
			let status = response.status();
			let error = response
				.json::<tg::Error>()
				.await
				.map_err(|error| tg::error!(!error, "failed to deserialize the error response"))?;
			let error = tg::error!(!error, status = %status, "the request failed");
			return Err(error);
		}
		let content_type = response
			.parse_header::<mime::Mime, _>(http::header::CONTENT_TYPE)
			.transpose()?;
		if !matches!(
			content_type
				.as_ref()
				.map(|content_type| (content_type.type_(), content_type.subtype())),
			Some((mime::TEXT, mime::EVENT_STREAM)),
		) {
			return Err(tg::error!(?content_type, "invalid content type"));
		}
		let stream = response
			.sse()
			.map_err(|error| tg::error!(!error, "failed to read an event"))
			.and_then(|event| {
				future::ready(
					if event.event.as_deref().is_some_and(|event| event == "error") {
						match event.try_into() {
							Ok(error) | Err(error) => Err(error),
						}
					} else {
						event.try_into()
					},
				)
			});
		Ok(stream)
	}
}
