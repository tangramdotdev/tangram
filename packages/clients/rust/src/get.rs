use {
	crate::prelude::*,
	futures::{Stream, TryStreamExt as _, future},
	serde_with::{DisplayFromStr, PickFirst, serde_as},
	tangram_futures::stream::TryExt as _,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
	tangram_uri::Uri,
	tangram_util::serde::is_false,
};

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
	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub availability: bool,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub metadata: bool,

	#[deser(flatten)]
	#[serde(flatten)]
	pub resolve: tg::resolve::Arg,
}

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(tag = "kind", content = "value", rename_all = "snake_case")]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum Output {
	Grant(tg::grant::get::Output),
	Group(tg::group::get::Output),
	Object(tg::object::get::Output),
	Organization(tg::organization::get::Output),
	Pointer(tg::graph::data::Pointer),
	Process(tg::process::get::Output),
	Remote(tg::remote::get::Output),
	Runner(tg::runner::get::Output),
	Sandbox(tg::sandbox::get::Output),
	Secret(tg::secret::get::Output),
	Tag(tg::tag::get::Output),
	Token(tg::token::get::Output),
	User(tg::user::get::Output),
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
		self.request_reference(&path, &arg).await
	}

	pub(crate) async fn request_reference<T, A>(
		&self,
		path: &str,
		arg: &A,
	) -> tg::Result<
		impl Stream<Item = tg::Result<tg::progress::Event<Option<T>>>> + Send + 'static + use<T, A>,
	>
	where
		T: deser::de::DeserializeOwned + Send + 'static,
		A: deser::Serialize,
	{
		let method = http::Method::GET;
		let uri = Uri::builder().path_raw(path).build().unwrap();
		let request = http::request::Builder::default()
			.method(method)
			.uri(uri)
			.header(http::header::ACCEPT, mime::TEXT_EVENT_STREAM.to_string())
			.arg(arg, tangram_http::body::Empty::new())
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
