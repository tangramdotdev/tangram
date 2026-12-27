use {
	crate::prelude::*,
	futures::{Stream, StreamExt as _},
	tangram_futures::stream::TryExt as _,
	tangram_http::request::builder::Ext as _,
	tangram_uri::Uri,
	tangram_util::deser::{ValueOrString, is_false},
};

pub const TANGRAM_CONTENT_TYPE: &str = "application/vnd.tangram.get";

#[derive(Clone, Debug, Default, deser::Deserialize, deser::Serialize)]
pub struct Arg {
	#[deser(as = ValueOrString)]
	#[deser(default, skip_serializing_if = is_false)]
	pub availability: bool,

	#[deser(as = ValueOrString)]
	#[deser(default, skip_serializing_if = is_false)]
	pub metadata: bool,

	#[deser(flatten)]
	pub resolve: tg::resolve::Arg,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum Output {
	#[tangram_serialize(id = 0)]
	Grant(tg::grant::get::Output),

	#[tangram_serialize(id = 1)]
	Group(tg::group::get::Output),

	#[tangram_serialize(id = 2)]
	Object(tg::object::get::Output),

	#[tangram_serialize(id = 3)]
	Organization(tg::organization::get::Output),

	#[tangram_serialize(id = 4)]
	Pointer(tg::graph::data::Pointer),

	#[tangram_serialize(id = 5)]
	Process(tg::process::get::Output),

	#[tangram_serialize(id = 6)]
	Remote(tg::remote::get::Output),

	#[tangram_serialize(id = 7)]
	Runner(tg::runner::get::Output),

	#[tangram_serialize(id = 8)]
	Sandbox(tg::sandbox::get::Output),

	#[tangram_serialize(id = 9)]
	Secret(tg::secret::get::Output),

	#[tangram_serialize(id = 10)]
	Tag(tg::tag::get::Output),

	#[tangram_serialize(id = 11)]
	Token(tg::token::get::Output),

	#[tangram_serialize(id = 12)]
	User(tg::user::get::Output),

	#[tangram_serialize(id = 13)]
	Watch(tg::watch::get::Output),
}

impl tg::Reference {
	pub async fn get(&self) -> tg::Result<tg::get::Output> {
		let instance = tg::instance()?;
		self.get_with_instance(instance).await
	}

	pub async fn get_with_instance<I: tg::Instance>(
		&self,
		instance: &I,
	) -> tg::Result<tg::get::Output> {
		self.try_get_with_instance(instance)
			.await?
			.ok_or_else(|| tg::error!("failed to get the reference"))
	}

	pub async fn try_get(&self) -> tg::Result<Option<tg::get::Output>> {
		let instance = tg::instance()?;
		self.try_get_with_instance(instance).await
	}

	pub async fn try_get_with_instance<I: tg::Instance>(
		&self,
		instance: &I,
	) -> tg::Result<Option<tg::get::Output>> {
		let stream = instance.try_get(self, tg::get::Arg::default()).await?;
		let Some(event) = std::pin::pin!(stream).try_last().await? else {
			return Ok(None);
		};
		let output = event
			.try_unwrap_output()
			.map_err(|_| tg::error!("expected the output"))?;
		Ok(output)
	}
}

impl tg::Session {
	pub async fn try_get(
		&self,
		reference: &tg::Reference,
		mut arg: tg::get::Arg,
	) -> tg::Result<
		impl Stream<Item = tg::Result<tg::progress::Event<Option<tg::get::Output>>>>
		+ Send
		+ 'static
		+ use<>,
	> {
		arg.resolve.options = reference.options().clone();
		let path = format!("/get/{}", reference.node());
		self.request_reference(&path, &arg, TANGRAM_CONTENT_TYPE)
			.await
	}

	pub(crate) async fn request_reference<T, A>(
		&self,
		path: &str,
		arg: &A,
		tangram_content_type: &'static str,
	) -> tg::Result<
		impl Stream<Item = tg::Result<tg::progress::Event<Option<T>>>> + Send + 'static + use<T, A>,
	>
	where
		T: deser::de::DeserializeOwned
			+ for<'de> tangram_serialize::Deserialize<'de>
			+ Send
			+ 'static,
		A: deser::Serialize,
	{
		let method = http::Method::GET;
		let uri = Uri::builder().path_raw(path).build().unwrap();
		let request = http::request::Builder::default()
			.method(method)
			.uri(uri)
			.header(http::header::ACCEPT, tangram_content_type)
			.arg(arg, tangram_http::body::Empty::new())
			.map_err(|error| tg::error!(!error, "failed to serialize the arg"))?
			.unwrap();
		let response = self
			.send(request)
			.await
			.map_err(|error| tg::error!(!error, "failed to send the request"))?;
		if !response.status().is_success() {
			return Err(crate::http::response_error(response).await);
		}
		let stream = self
			.response_stream(response, tangram_content_type)?
			.map(tangram_futures::retry::once);
		Ok(stream)
	}
}
