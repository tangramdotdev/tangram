use {
	crate::prelude::*,
	serde_with::{DisplayFromStr, PickFirst, serde_as},
	tangram_http::{request::builder::Ext as _, response::Ext as _},
	tangram_uri::Uri,
	tokio::io::AsyncRead,
};

#[cfg(test)]
mod tests;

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
	#[deser(as = Option<deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>>)]
	#[serde_as(as = "Option<PickFirst<(_, DisplayFromStr)>>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub checkout_pointers: Option<bool>,
}

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
pub struct Output {
	pub blob: tg::blob::Id,
}

impl tg::Client {
	/// Write buffered data, retaining the body for recoverable transport retries.
	pub async fn write_bytes(
		&self,
		arg: Arg,
		bytes: impl Into<bytes::Bytes>,
	) -> tg::Result<Output> {
		self.session(&self.context).write_bytes(arg, bytes).await
	}
}

impl tg::Session {
	pub async fn write(
		&self,
		arg: Arg,
		reader: impl AsyncRead + Send + 'static,
	) -> tg::Result<tg::write::Output> {
		let body = tangram_http::body::Boxed::with_reader(reader);
		let request = write_request(&arg, body)?;
		let response = self
			.send(request)
			.await
			.map_err(|error| tg::error!(!error, "failed to send the request"))?;

		write_response(response).await
	}

	/// Write buffered data, retaining the body for recoverable transport retries.
	pub async fn write_bytes(
		&self,
		arg: Arg,
		bytes: impl Into<bytes::Bytes>,
	) -> tg::Result<tg::write::Output> {
		let body = tangram_http::body::Bytes::new(bytes);
		let request = write_request(&arg, body)?;
		let response = self
			.send_with_retry(request)
			.await
			.map_err(|error| tg::error!(!error, "failed to send the request"))?;

		write_response(response).await
	}
}

fn write_request<B>(
	arg: &Arg,
	body: B,
) -> tg::Result<http::Request<tangram_http::body::arg::Body<B>>>
where
	B: http_body::Body<Data = bytes::Bytes>,
{
	let method = http::Method::POST;
	let uri = Uri::builder().path("/write").build().unwrap();
	let request = http::request::Builder::default()
		.method(method)
		.uri(uri)
		.header(http::header::ACCEPT, mime::APPLICATION_JSON.to_string())
		.header(
			http::header::CONTENT_TYPE,
			mime::APPLICATION_OCTET_STREAM.to_string(),
		)
		.arg(arg, body)
		.map_err(|error| tg::error!(!error, "failed to serialize the arg"))?
		.unwrap();

	Ok(request)
}

async fn write_response(response: http::Response<tangram_http::body::Boxed>) -> tg::Result<Output> {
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
