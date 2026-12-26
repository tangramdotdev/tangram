use {
	crate::prelude::*,
	futures::Stream,
	tangram_http::request::builder::Ext as _,
	tangram_util::deser::{is_default, is_false},
};

pub const TANGRAM_CONTENT_TYPE: &str = "application/vnd.tangram.pull";

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct Arg {
	#[deser(default, skip_serializing_if = is_default)]
	pub ancestors: tg::node::AncestorsPull,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub destination: Option<tg::Location>,

	#[deser(default, skip_serializing_if = is_false)]
	pub eager: bool,

	#[deser(default, skip_serializing_if = is_false)]
	pub force: bool,

	#[deser(default, skip_serializing_if = is_false)]
	pub group_children: bool,

	pub nodes: Vec<tg::node::Arg>,

	#[deser(default, skip_serializing_if = is_false)]
	pub metadata: bool,

	#[deser(default, skip_serializing_if = is_false)]
	pub organization_children: bool,

	#[deser(default, skip_serializing_if = is_false)]
	pub process_children: bool,

	#[deser(default, skip_serializing_if = is_false)]
	pub process_command_objects: bool,

	#[deser(default, skip_serializing_if = is_false)]
	pub process_error_objects: bool,

	#[deser(default, skip_serializing_if = is_false)]
	pub process_log_objects: bool,

	#[deser(default, skip_serializing_if = is_false)]
	pub process_output_objects: bool,

	#[deser(default, skip_serializing_if = is_false)]
	pub sandbox_processes: bool,

	#[deser(default, skip_serializing_if = Option::is_none)]
	/// The source location. An absent source selects the default remote.
	pub source: Option<tg::Location>,

	#[deser(default, skip_serializing_if = is_false)]
	pub tag_targets: bool,

	#[deser(default, skip_serializing_if = is_false)]
	pub user_children: bool,
}

pub type Header = tg::push::Header;

pub type Output = tg::push::Output;

impl Default for Arg {
	fn default() -> Self {
		Self {
			ancestors: tg::node::AncestorsPull::default(),
			destination: Some(tg::Location::Local(tg::location::Local::default())),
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
			sandbox_processes: false,
			source: None,
			tag_targets: true,
			user_children: false,
		}
	}
}

impl From<tg::pull::Arg> for tg::push::Arg {
	fn from(value: tg::pull::Arg) -> Self {
		Self {
			ancestors: value.ancestors,
			destination: value.destination,
			eager: value.eager,
			force: value.force,
			group_children: value.group_children,
			nodes: value.nodes,
			metadata: value.metadata,
			organization_children: value.organization_children,
			process_children: value.process_children,
			process_command_objects: value.process_command_objects,
			process_error_objects: value.process_error_objects,
			process_log_objects: value.process_log_objects,
			process_output_objects: value.process_output_objects,
			public: false,
			sandbox_processes: value.sandbox_processes,
			source: value.source,
			tag_targets: value.tag_targets,
			user_children: value.user_children,
		}
	}
}

impl tg::Session {
	pub async fn pull(
		&self,
		arg: tg::pull::Arg,
	) -> tg::Result<(
		tg::pull::Header,
		impl Stream<Item = tg::Result<tg::progress::Event<tg::pull::Output>>> + Send + 'static + use<>,
	)> {
		let method = http::Method::POST;
		let uri = "/pull";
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
			.send_with_retry(request)
			.await
			.map_err(|error| tg::error!(!error, "failed to send the request"))?;
		if !response.status().is_success() {
			return Err(crate::http::response_error(response).await);
		}
		self.response_stream_with_header(response, TANGRAM_CONTENT_TYPE)
			.await
	}
}
