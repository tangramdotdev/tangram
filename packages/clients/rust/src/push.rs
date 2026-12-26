use {
	crate::prelude::*,
	futures::{Stream, TryStreamExt as _, future},
	std::ops::AddAssign,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
	tangram_util::serde::{is_default, is_false},
};

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
pub struct Arg {
	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	pub ancestors: tg::node::AncestorsPull,

	/// The destination location. An absent destination selects the default remote.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub destination: Option<tg::Location>,

	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub eager: bool,

	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub force: bool,

	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub group_children: bool,

	pub nodes: Vec<tg::node::Arg>,

	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub metadata: bool,

	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub organization_children: bool,

	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub process_children: bool,

	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub process_command_objects: bool,

	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub process_error_objects: bool,

	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub process_log_objects: bool,

	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub process_output_objects: bool,

	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub public: bool,

	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub sandbox_processes: bool,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	/// The source location. An absent source selects the default remote.
	pub source: Option<tg::Location>,

	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub tag_targets: bool,

	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub user_children: bool,
}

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
pub struct Header {
	#[tangram_serialize(id = 0)]
	pub nodes: Vec<tg::Id>,
}

#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
pub struct Output {
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	pub nodes: Vec<tg::Id>,

	pub skipped: Amounts,

	pub transferred: Amounts,
}

#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
pub struct Amounts {
	pub bytes: u64,
	pub groups: u64,
	pub objects: u64,
	pub organizations: u64,
	pub processes: u64,
	pub sandboxes: u64,
	pub secrets: u64,
	pub tags: u64,
	pub users: u64,
}

impl tg::Session {
	pub async fn push(
		&self,
		arg: tg::push::Arg,
	) -> tg::Result<(
		tg::push::Header,
		impl Stream<Item = tg::Result<tg::progress::Event<tg::push::Output>>> + Send + 'static + use<>,
	)> {
		let method = http::Method::POST;
		let uri = "/push";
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
		// Read the header before consuming the progress stream.
		let mut reader = response.reader();
		let header = tangram_http::body::header::get(
			&mut reader,
			self.client().http.max_header_length,
			tangram_http::body::encoding::Encoding::Json,
		)
		.await
		.map_err(|error| tg::error!(!error, "failed to deserialize the header"))?;

		let stream = tangram_http::sse::decode(reader)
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
		Ok((header, stream))
	}
}

impl Default for Arg {
	fn default() -> Self {
		Self {
			ancestors: tg::node::AncestorsPull::default(),
			destination: None,
			eager: false,
			force: false,
			group_children: false,
			nodes: Vec::new(),
			metadata: false,
			organization_children: false,
			process_children: false,
			process_command_objects: false,
			process_error_objects: true,
			process_log_objects: false,
			process_output_objects: true,
			public: false,
			sandbox_processes: false,
			source: Some(tg::Location::Local(tg::location::Local::default())),
			tag_targets: true,
			user_children: false,
		}
	}
}

impl AddAssign<&tg::sync::ProgressMessage> for Output {
	fn add_assign(&mut self, other: &tg::sync::ProgressMessage) {
		self.skipped += &other.skipped;
		self.transferred += &other.transferred;
	}
}

impl AddAssign<&tg::sync::ProgressMessageAmounts> for Amounts {
	fn add_assign(&mut self, other: &tg::sync::ProgressMessageAmounts) {
		self.bytes += other.bytes;
		self.groups += other.groups;
		self.objects += other.objects;
		self.organizations += other.organizations;
		self.processes += other.processes;
		self.sandboxes += other.sandboxes;
		self.secrets += other.secrets;
		self.tags += other.tags;
		self.users += other.users;
	}
}
