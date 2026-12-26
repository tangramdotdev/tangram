use {
	crate::prelude::*,
	bytes::{Buf as _, Bytes},
	serde_with::{DisplayFromStr, PickFirst, serde_as},
	tangram_http::{request::builder::Ext as _, response::Ext as _},
	tangram_uri::Uri,
	tangram_util::serde::{BytesBase64, is_false},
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
	/// The ancestors in order from the root, excluding the target.
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	pub ancestors: Vec<tg::Id>,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub availability: bool,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::location::Arg>,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub metadata: bool,
}

#[serde_as]
#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
pub struct Output {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub availability: Option<tg::object::Availability>,

	#[deser(as = deser::adapters::Base64)]
	#[serde_as(as = "BytesBase64")]
	pub bytes: Bytes,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub metadata: Option<tg::object::Metadata>,

	pub permissions: tg::authorization::permission::object::Set,
}

#[derive(Clone, Debug, Default)]
pub struct Options {
	pub location: Option<tg::location::Arg>,
}

#[derive(tangram_serialize::Deserialize, tangram_serialize::Serialize)]
struct Header {
	#[tangram_serialize(id = 0)]
	availability: Option<tg::object::Availability>,
	#[tangram_serialize(id = 2)]
	metadata: Option<tg::object::Metadata>,
	#[tangram_serialize(id = 5)]
	permissions: tg::authorization::permission::object::Set,
	#[tangram_serialize(id = 3)]
	size: usize,
}

impl Output {
	pub fn serialize(self) -> tg::Result<[Bytes; 2]> {
		// Frame the response with a Tangram header followed by the original object bytes.
		let header = Header {
			availability: self.availability,
			metadata: self.metadata,
			permissions: self.permissions,
			size: self.bytes.len(),
		};
		let header = tangram_serialize::to_vec(&header)
			.map_err(|error| tg::error!(!error, "failed to serialize the object get header"))?;
		let chunks = [header.into(), self.bytes];

		Ok(chunks)
	}

	pub fn deserialize(mut bytes: Bytes) -> tg::Result<Self> {
		// Decode the header and retain a slice of the response for the object bytes.
		let mut deserializer = tangram_serialize::Deserializer::new(&bytes);
		let header = deserializer
			.deserialize::<Header>()
			.map_err(|error| tg::error!(!error, "failed to deserialize the object get header"))?;
		let position = deserializer.position();
		bytes.advance(position);
		if bytes.len() != header.size {
			return Err(tg::error!("invalid object get body size"));
		}
		let output = Self {
			availability: header.availability,
			bytes,
			metadata: header.metadata,
			permissions: header.permissions,
		};

		Ok(output)
	}
}

impl tg::Session {
	pub async fn try_get_object(
		&self,
		id: &tg::object::Id,
		arg: tg::object::get::Arg,
	) -> tg::Result<Option<tg::object::get::Output>> {
		let method = http::Method::GET;
		let path = format!("/objects/{id}");
		let uri = Uri::builder().path(&path).build().unwrap();
		let request = http::request::Builder::default()
			.method(method)
			.uri(uri)
			.header(
				http::header::ACCEPT,
				mime::APPLICATION_OCTET_STREAM.to_string(),
			)
			.arg(&arg, tangram_http::body::Empty::new())
			.map_err(|error| tg::error!(!error, "failed to serialize the arg"))?
			.unwrap();
		let response = self
			.send_with_retry(request)
			.await
			.map_err(|error| tg::error!(!error, "failed to send the request"))?;
		if response.status() == http::StatusCode::NOT_FOUND {
			return Ok(None);
		}
		if !response.status().is_success() {
			let status = response.status();
			let error = response
				.json::<tg::Error>()
				.await
				.map_err(|error| tg::error!(!error, "failed to deserialize the error response"))?;
			let error = tg::error!(!error, status = %status, "the request failed");
			return Err(error);
		}
		let bytes = response
			.bytes()
			.await
			.map_err(|error| tg::error!(!error, "failed to read the response body"))?;
		let output = Output::deserialize(bytes)?;
		Ok(Some(output))
	}
}
