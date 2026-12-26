use {
	crate::prelude::*,
	bytes::Bytes,
	serde_with::serde_as,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
	tangram_util::serde::BytesBase64,
};

#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Arg {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::location::Arg>,

	#[tangram_serialize(id = 1)]
	pub objects: Vec<Object>,

	#[deser(default, skip_serializing_if = tangram_util::serde::is_false)]
	#[serde(default, skip_serializing_if = "tangram_util::serde::is_false")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "tangram_util::serde::is_false")]
	pub public: bool,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(deserialize_as = deser::adapters::TryFromInto<Input>)]
pub struct Object {
	#[tangram_serialize(id = 1)]
	#[deser(as = deser::adapters::Base64)]
	#[serde_as(as = "BytesBase64")]
	pub bytes: Bytes,

	#[tangram_serialize(id = 0)]
	pub id: tg::object::Id,
}

#[serde_as]
#[derive(deser::Deserialize, serde::Deserialize)]
struct Input {
	#[deser(as = Option<deser::adapters::Base64>)]
	#[serde_as(as = "Option<BytesBase64>")]
	#[deser(default)]
	#[serde(default)]
	bytes: Option<Bytes>,

	#[deser(default)]
	#[serde(default)]
	data: Option<tg::object::Data>,

	id: tg::object::Id,
}

impl Arg {
	pub fn serialize(&self) -> tg::Result<Bytes> {
		let mut bytes = Vec::new();
		bytes.push(0);
		tangram_serialize::to_writer(&mut bytes, self)
			.map_err(|error| tg::error!(!error, "failed to serialize the data"))?;
		Ok(bytes.into())
	}

	pub fn deserialize<'a>(bytes: impl Into<tg::bytes::Cow<'a>>) -> tg::Result<Self> {
		let bytes = bytes.into();
		let bytes = bytes.as_ref();
		if bytes.is_empty() {
			return Err(tg::error!("missing format byte"));
		}
		let format = bytes[0];
		match format {
			0 => {
				let context = tangram_serialize::Context::builder()
					.deny_unknown_fields(true)
					.build();
				tangram_serialize::from_slice_with_context(&bytes[1..], context)
					.map_err(|error| tg::error!(!error, "failed to deserialize the data"))
			},
			b'{' => tangram_http::request::json()
				.from_slice(bytes)
				.map_err(|error| tg::error!(!error, "failed to deserialize the data")),
			_ => Err(tg::error!("invalid format")),
		}
	}
}

impl<'de> serde::Deserialize<'de> for Object {
	fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
	where
		D: serde::Deserializer<'de>,
	{
		let input = Input::deserialize(deserializer)?;
		Self::try_from(input).map_err(serde::de::Error::custom)
	}
}

impl TryFrom<Input> for Object {
	type Error = tg::Error;
	fn try_from(helper: Input) -> tg::Result<Self> {
		let bytes = match (helper.bytes, helper.data) {
			(Some(bytes), None) => bytes,
			(None, Some(data)) => {
				if data.kind() != helper.id.kind() {
					return Err(tg::error!("invalid object kind"));
				}
				data.serialize()?
			},
			(Some(_), Some(_)) | (None, None) => {
				return Err(tg::error!("expected bytes or data"));
			},
		};
		Ok(Self {
			bytes,
			id: helper.id,
		})
	}
}

impl tg::Session {
	pub async fn post_object_batch(&self, arg: tg::object::batch::Arg) -> tg::Result<()> {
		let method = http::Method::POST;
		let uri = "/objects/batch";
		let body = arg.serialize()?;
		let request = http::request::Builder::default()
			.method(method)
			.uri(uri)
			.header(
				http::header::CONTENT_TYPE,
				mime::APPLICATION_OCTET_STREAM.to_string(),
			)
			.bytes(body)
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

		Ok(())
	}
}
