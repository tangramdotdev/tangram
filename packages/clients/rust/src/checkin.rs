use {
	crate::prelude::*,
	futures::{Stream, TryStreamExt as _, future},
	serde_with::{DisplayFromStr, PickFirst, serde_as},
	std::{path::PathBuf, pin::pin},
	tangram_futures::stream::TryExt as _,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
	tangram_util::serde::{
		CommaSeparatedString, is_default, is_false, is_true, return_false, return_true,
	},
};

#[cfg(test)]
mod tests;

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
	pub options: Options,

	pub path: PathBuf,

	#[deser(as = deser::adapters::Separated<',', deser::adapters::DisplayFromStr>)]
	#[serde_as(as = "CommaSeparatedString")]
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	pub updates: Vec<tg::specifier::Pattern>,
}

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
pub struct Options {
	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default = return_true(), skip_serializing_if = is_true)]
	#[serde(default = "return_true", skip_serializing_if = "is_true")]
	pub checkout_pointers: bool,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub destructive: bool,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub deterministic: bool,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default = return_true(), skip_serializing_if = is_true)]
	#[serde(default = "return_true", skip_serializing_if = "is_true")]
	pub ignore: bool,

	#[deser(default = default_lock(), skip_serializing_if = is_default_lock)]
	#[serde(default = "default_lock", skip_serializing_if = "is_default_lock")]
	pub lock: Option<Lock>,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub locked: bool,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub public: bool,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub root: bool,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default = return_true(), skip_serializing_if = is_true)]
	#[serde(default = "return_true", skip_serializing_if = "is_true")]
	pub solve: bool,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default = return_true(), skip_serializing_if = is_true)]
	#[serde(default = "return_true", skip_serializing_if = "is_true")]
	pub source_dependencies: bool,

	#[deser(alias = "tag_ttl", default, skip_serializing_if = is_default)]
	#[serde(alias = "tag_ttl", default, skip_serializing_if = "is_default")]
	pub tag_time_to_live: tg::remote::cache::TimeToLive,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default = return_false(), skip_serializing_if = is_false)]
	#[serde(default = "return_false", skip_serializing_if = "is_false")]
	pub unsolved_dependencies: bool,

	/// Whether to watch the source, defaulting to true for non-destructive checkins.
	#[deser(as = Option<deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>>)]
	#[serde_as(as = "Option<PickFirst<(_, DisplayFromStr)>>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub watch: Option<bool>,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	Eq,
	Hash,
	PartialEq,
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
pub enum Lock {
	#[default]
	Auto,
	Attr,
	File,
}

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
pub struct Output {
	/// The checked-in artifact.
	pub artifact: tg::artifact::Id,

	/// The canonical path or store entry from which the artifact was checked in.
	pub source: Source,
}

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(rename_all = "snake_case", tag = "kind")]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum Source {
	Path {
		path: PathBuf,
	},
	Store {
		/// The root of the store entry.
		id: tg::artifact::Id,

		/// The path within the entry, omitted for the root itself.
		#[deser(default, skip_serializing_if = Option::is_none)]
		#[serde(default, skip_serializing_if = "Option::is_none")]
		path: Option<PathBuf>,
	},
}

pub async fn checkin(arg: tg::checkin::Arg) -> tg::Result<Output> {
	let instance = tg::instance()?;
	checkin_with_instance(instance, arg).await
}

pub async fn checkin_with_instance<I>(instance: &I, arg: tg::checkin::Arg) -> tg::Result<Output>
where
	I: tg::Instance,
{
	let stream = instance.checkin(arg).await?;
	let output = pin!(stream)
		.try_last()
		.await?
		.and_then(|event| event.try_unwrap_output().ok())
		.ok_or_else(|| tg::error!("stream ended without output"))?;
	Ok(output)
}

impl tg::Session {
	pub async fn checkin(
		&self,
		arg: tg::checkin::Arg,
	) -> tg::Result<
		impl Stream<Item = tg::Result<tg::progress::Event<tg::checkin::Output>>>
		+ Send
		+ 'static
		+ use<>,
	> {
		let method = http::Method::POST;
		let uri = "/checkin";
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

impl Options {
	#[must_use]
	pub fn watch(&self) -> bool {
		self.watch.unwrap_or(!self.destructive)
	}
}

impl Default for Options {
	fn default() -> Self {
		Self {
			checkout_pointers: true,
			destructive: false,
			deterministic: false,
			ignore: true,
			lock: Some(Lock::default()),
			locked: false,
			public: false,
			root: false,
			solve: true,
			source_dependencies: true,
			tag_time_to_live: tg::remote::cache::TimeToLive::default(),
			unsolved_dependencies: false,
			watch: None,
		}
	}
}

impl From<Source> for tg::referent::Options {
	fn from(source: Source) -> Self {
		match source {
			Source::Path { path } => Self::with_path(path),
			Source::Store {
				id,
				path: Some(path),
			} => Self {
				id: Some(id.into()),
				path: Some(path),
				..Default::default()
			},
			Source::Store { path: None, .. } => Self::default(),
		}
	}
}

#[expect(clippy::unnecessary_wraps)]
pub(crate) fn default_lock() -> Option<Lock> {
	Some(Lock::default())
}

#[expect(clippy::ref_option, clippy::trivially_copy_pass_by_ref)]
pub(crate) fn is_default_lock(lock: &Option<Lock>) -> bool {
	*lock == Some(Lock::Auto)
}
