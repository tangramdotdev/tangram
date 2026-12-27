use {
	crate::prelude::*,
	futures::{Stream, StreamExt as _},
	std::{path::PathBuf, pin::pin},
	tangram_futures::stream::TryExt as _,
	tangram_http::request::builder::Ext as _,
	tangram_util::deser::{
		ValueOrString, is_default, is_false, is_true, return_false, return_true,
	},
};

#[cfg(test)]
mod tests;

pub const TANGRAM_CONTENT_TYPE: &str = "application/vnd.tangram.checkin";

#[derive(Clone, Debug, Eq, Hash, PartialEq, deser::Deserialize, deser::Serialize)]
pub struct Arg {
	pub options: Options,

	pub path: PathBuf,

	#[deser(as = deser::adapters::Separated<',', deser::adapters::DisplayFromStr>)]
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	pub updates: Vec<tg::specifier::Pattern>,
}

#[derive(
	Clone,
	Debug,
	Eq,
	Hash,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Options {
	#[deser(as = ValueOrString)]
	#[deser(default = return_true(), skip_serializing_if = is_true)]
	#[tangram_serialize(id = 0)]
	pub checkout_pointers: bool,

	#[deser(as = ValueOrString)]
	#[deser(default, skip_serializing_if = is_false)]
	#[tangram_serialize(id = 1)]
	pub destructive: bool,

	#[deser(as = ValueOrString)]
	#[deser(default, skip_serializing_if = is_false)]
	#[tangram_serialize(id = 2)]
	pub deterministic: bool,

	#[deser(as = ValueOrString)]
	#[deser(default = return_true(), skip_serializing_if = is_true)]
	#[tangram_serialize(id = 3)]
	pub ignore: bool,

	#[deser(default = default_lock(), skip_serializing_if = is_default_lock)]
	#[tangram_serialize(id = 4)]
	pub lock: Option<Lock>,

	#[deser(as = ValueOrString)]
	#[deser(default, skip_serializing_if = is_false)]
	#[tangram_serialize(id = 5)]
	pub locked: bool,

	#[deser(as = ValueOrString)]
	#[deser(default, skip_serializing_if = is_false)]
	#[tangram_serialize(id = 6)]
	pub public: bool,

	#[deser(as = ValueOrString)]
	#[deser(default, skip_serializing_if = is_false)]
	#[tangram_serialize(id = 7)]
	pub root: bool,

	#[deser(as = ValueOrString)]
	#[deser(default = return_true(), skip_serializing_if = is_true)]
	#[tangram_serialize(id = 8)]
	pub solve: bool,

	#[deser(as = ValueOrString)]
	#[deser(default = return_true(), skip_serializing_if = is_true)]
	#[tangram_serialize(id = 9)]
	pub source_dependencies: bool,

	#[deser(alias = "tag_ttl", default, skip_serializing_if = is_default)]
	#[tangram_serialize(id = 10)]
	pub tag_time_to_live: tg::remote::cache::TimeToLive,

	#[deser(as = ValueOrString)]
	#[deser(default = return_false(), skip_serializing_if = is_false)]
	#[tangram_serialize(id = 11)]
	pub unsolved_dependencies: bool,

	/// Whether to watch the source, defaulting to true for non-destructive checkins.
	#[deser(as = Option<ValueOrString>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[tangram_serialize(id = 12)]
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
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(as = deser::adapters::DisplayFromStr)]
#[display(rename_all = "snake_case")]
#[from_str(rename_all = "snake_case")]
pub enum Lock {
	#[default]
	#[tangram_serialize(id = 0)]
	Auto,

	#[tangram_serialize(id = 1)]
	Attr,

	#[tangram_serialize(id = 2)]
	File,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Output {
	/// The checked-in artifact.
	#[tangram_serialize(id = 0)]
	pub artifact: tg::artifact::Id,

	/// The canonical path or store entry from which the artifact was checked in.
	#[tangram_serialize(id = 1)]
	pub source: Source,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(rename_all = "snake_case", tag = "kind")]
pub enum Source {
	#[tangram_serialize(id = 0)]
	Path {
		#[tangram_serialize(id = 0)]
		path: PathBuf,
	},

	#[tangram_serialize(id = 1)]
	Store {
		/// The root of the store entry.
		#[tangram_serialize(id = 0)]
		id: tg::artifact::Id,

		/// The path within the entry, omitted for the root itself.
		#[deser(default, skip_serializing_if = Option::is_none)]
		#[tangram_serialize(id = 1)]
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
			.header(http::header::ACCEPT, TANGRAM_CONTENT_TYPE)
			.header(
				http::header::CONTENT_TYPE,
				mime::APPLICATION_JSON.to_string(),
			)
			.json(arg)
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
			.response_stream(response, TANGRAM_CONTENT_TYPE)?
			.map(tangram_futures::retry::once);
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
