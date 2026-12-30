use {
	crate::prelude::*,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
	tangram_util::deser::ValueOrString,
};

/// List paths in the selected index, ordered depth first. Paths are root first and exclude the target.
#[derive(Clone, Debug, Default, deser::Deserialize, deser::Serialize)]
pub struct Arg {
	/// Resume immediately after this path.
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	pub after: Vec<tg::Id>,

	/// The maximum number of edges to follow from the target. A path can be omitted if proving read access requires an ancestor beyond this depth.
	#[deser(as = Option<ValueOrString>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub depth: Option<u32>,

	#[deser(as = Option<ValueOrString>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub limit: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub location: Option<tg::location::Arg>,

	/// End each branch at its first ancestor of this kind.
	#[deser(as = Option<deser::adapters::DisplayFromStr>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub until: Option<tg::id::Kind>,

	/// Only include paths whose first process is indexed at this remote.
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub until_remote: Option<String>,
}

#[derive(Clone, Debug, Default, deser::Deserialize, deser::Serialize)]
pub struct Output {
	/// Resume after this path. A page may be empty if the visit limit was reached before a match.
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub next: Option<Vec<tg::Id>>,

	pub paths: Vec<Vec<tg::Id>>,
}

impl tg::Session {
	pub async fn ancestors(&self, id: &tg::Id, arg: Arg) -> tg::Result<Output> {
		let request = http::request::Builder::default()
			.method(http::Method::GET)
			.uri(format!("/ancestors/{id}"))
			.header(http::header::ACCEPT, mime::APPLICATION_JSON.to_string())
			.arg(&arg, tangram_http::body::Empty::new())
			.map_err(|error| tg::error!(!error, "failed to serialize the arg"))?
			.unwrap();
		let response = self
			.send(request)
			.await
			.map_err(|error| tg::error!(!error, "failed to send the request"))?;
		if !response.status().is_success() {
			return Err(crate::http::response_error(response).await);
		}
		let output = response
			.json()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the response"))?;
		Ok(output)
	}
}
