use {
	crate::prelude::*,
	serde_with::{DisplayFromStr, PickFirst, serde_as},
	tangram_http::{request::builder::Ext as _, response::Ext as _},
	tangram_uri::Uri,
	tangram_util::serde::{is_default, is_false, is_true, return_true},
};

#[serde_as]
#[derive(
	Clone,
	Debug,
	Eq,
	Hash,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
pub struct Arg {
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub cached: bool,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cursor: Option<String>,

	#[deser(default = return_true(), skip_serializing_if = is_true)]
	#[serde(default = "return_true", skip_serializing_if = "is_true")]
	pub groups: bool,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[deser(as = Option<deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>>)]
	#[serde_as(as = "Option<PickFirst<(_, DisplayFromStr)>>")]
	pub limit: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::location::Arg>,

	#[deser(default = return_true(), skip_serializing_if = is_true)]
	#[serde(default = "return_true", skip_serializing_if = "is_true")]
	pub organizations: bool,

	pub pattern: tg::specifier::Pattern,

	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub reverse: bool,

	#[deser(default = return_true(), skip_serializing_if = is_true)]
	#[serde(default = "return_true", skip_serializing_if = "is_true")]
	pub secrets: bool,

	#[deser(default = return_true(), skip_serializing_if = is_true)]
	#[serde(default = "return_true", skip_serializing_if = "is_true")]
	pub tags: bool,

	#[deser(alias = "ttl", default, skip_serializing_if = is_default)]
	#[serde(alias = "ttl", default, skip_serializing_if = "is_default")]
	pub time_to_live: tg::remote::cache::TimeToLive,

	#[deser(default = return_true(), skip_serializing_if = is_true)]
	#[serde(default = "return_true", skip_serializing_if = "is_true")]
	pub users: bool,
}

pub type Item = tg::list::Item;
pub type Output = tg::list::Output;

impl Default for Arg {
	fn default() -> Self {
		Self {
			cached: false,
			cursor: None,
			groups: true,
			limit: None,
			location: None,
			organizations: true,
			pattern: tg::specifier::Pattern::default(),
			reverse: false,
			secrets: true,
			tags: true,
			time_to_live: tg::remote::cache::TimeToLive::default(),
			users: true,
		}
	}
}

impl tg::Session {
	pub async fn match_(&self, arg: tg::match_::Arg) -> tg::Result<tg::match_::Output> {
		let method = http::Method::GET;
		let uri = Uri::builder().path("/match").build().unwrap();
		let request = http::request::Builder::default()
			.method(method)
			.uri(uri)
			.header(http::header::ACCEPT, mime::APPLICATION_JSON.to_string())
			.arg(&arg, tangram_http::body::Empty::new())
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
		let output = response
			.json()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the response"))?;

		Ok(output)
	}
}
