use {
	crate::prelude::*,
	futures::{Stream, TryStreamExt as _, future},
	serde_with::{DisplayFromStr, PickFirst, serde_as},
	std::path::PathBuf,
	tangram_futures::stream::TryExt as _,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
	tangram_uri::Uri,
	tangram_util::serde::{is_default, is_false},
};

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Arg {
	/// The path from the root to the starting object, excluding that object.
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	pub ancestors: Vec<tg::Id>,

	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[serde(default, skip_serializing_if = "is_false")]
	pub availability: bool,

	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[serde(default, skip_serializing_if = "is_false")]
	pub cached: bool,

	#[serde_as(deserialize_as = "crate::checkin::OptionsArg")]
	#[serde(default, skip_serializing_if = "is_default")]
	pub checkin: tg::checkin::Options,

	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[serde(default, skip_serializing_if = "is_false")]
	pub follow: bool,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub get: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub id: Option<tg::object::Id>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::location::Arg>,

	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[serde(default, skip_serializing_if = "is_false")]
	pub metadata: bool,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub name: Option<String>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub source: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub store: Option<tg::artifact::Id>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub tag: Option<tg::Specifier>,

	#[serde(alias = "ttl", default, skip_serializing_if = "is_default")]
	pub time_to_live: tg::remote::cache::TimeToLive,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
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

impl Arg {
	#[must_use]
	pub fn with_reference_options(options: tg::reference::Options) -> Self {
		Self {
			ancestors: options.ancestors,
			follow: options.follow,
			get: options.get,
			id: options.id,
			location: options.location,
			name: options.name,
			path: options.path,
			source: options.source,
			store: options.store,
			tag: options.tag,
			..Self::default()
		}
	}

	#[must_use]
	pub fn reference_options(&self) -> tg::reference::Options {
		tg::reference::Options {
			ancestors: self.ancestors.clone(),
			follow: self.follow,
			get: self.get.clone(),
			id: self.id.clone(),
			location: self.location.clone(),
			name: self.name.clone(),
			path: self.path.clone(),
			source: self.source.clone(),
			store: self.store.clone(),
			tag: self.tag.clone(),
		}
	}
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
		arg: tg::get::Arg,
	) -> tg::Result<
		impl Stream<Item = tg::Result<tg::progress::Event<Option<tg::get::Output>>>>
		+ Send
		+ 'static
		+ use<>,
	> {
		let arg = Arg {
			availability: arg.availability,
			cached: arg.cached,
			checkin: arg.checkin,
			metadata: arg.metadata,
			time_to_live: arg.time_to_live,
			..Arg::with_reference_options(reference.options().clone())
		};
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
		T: serde::de::DeserializeOwned + Send + 'static,
		A: serde::Serialize,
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
