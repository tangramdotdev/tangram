use {
	crate::prelude::*,
	futures::stream::BoxStream,
	std::ops::ControlFlow,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
	tangram_uri::Uri,
};

pub type ClientResponse = tg::control::Response<ClientResponseOutput, tg::control::Retry>;

pub const TANGRAM_CONTENT_TYPE: &str = "application/vnd.tangram.sandbox-control";

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum ClientMessage {
	#[tangram_serialize(id = 0)]
	Ack(ClientAck),

	#[tangram_serialize(id = 1)]
	Notification(ClientNotification),

	#[tangram_serialize(id = 2)]
	Request(ClientRequest),

	#[tangram_serialize(id = 3)]
	Response(ClientResponse),
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum ServerMessage {
	#[tangram_serialize(id = 0)]
	Ack(ServerAck),

	#[tangram_serialize(id = 1)]
	Notification(ServerNotification),

	#[tangram_serialize(id = 2)]
	Request(ServerRequest),

	#[tangram_serialize(id = 3)]
	Response(ServerResponse),
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct ClientAck {
	#[tangram_serialize(id = 0)]
	pub id: String,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(
	deny_unknown_fields,
	content = "value",
	rename_all = "snake_case",
	tag = "kind"
)]
pub enum ClientNotification {
	#[tangram_serialize(id = 0)]
	End,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
#[tangram_serialize(deny_unknown_fields)]
pub struct ClientRequest {
	#[tangram_serialize(deserialize_with = "crate::request::deserialize", id = 0)]
	pub arg: ClientRequestArg,

	#[tangram_serialize(id = 1)]
	pub id: String,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(
	deny_unknown_fields,
	content = "value",
	rename_all = "snake_case",
	tag = "kind"
)]
pub enum ClientRequestArg {
	#[tangram_serialize(id = 1)]
	Destroy(DestroyClientRequestArg),

	#[tangram_serialize(id = 2)]
	Stop(StopClientRequestArg),
}

#[derive(
	Clone,
	Debug,
	derive_more::TryUnwrap,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum ClientResponseOutput {
	#[tangram_serialize(id = 0)]
	Destroy(DestroyClientResponseOutput),

	#[tangram_serialize(id = 1)]
	Get(GetClientResponseOutput),

	#[tangram_serialize(id = 2)]
	GetProcesses(GetProcessesClientResponseOutput),

	#[tangram_serialize(id = 3)]
	SpawnProcess(SpawnProcessClientResponseOutput),

	#[tangram_serialize(id = 6)]
	Start(StartClientResponseOutput),

	#[tangram_serialize(id = 4)]
	Stop(StopClientResponseOutput),
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct ServerAck {
	#[tangram_serialize(id = 0)]
	pub id: String,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum ServerNotification {}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
#[tangram_serialize(deny_unknown_fields)]
pub struct ServerRequest {
	#[tangram_serialize(deserialize_with = "crate::request::deserialize", id = 0)]
	pub arg: ServerRequestArg,

	#[tangram_serialize(id = 1)]
	pub id: String,
}

#[derive(
	Clone,
	Debug,
	derive_more::TryUnwrap,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(
	deny_unknown_fields,
	content = "value",
	rename_all = "snake_case",
	tag = "kind"
)]
pub enum ServerRequestArg {
	#[tangram_serialize(id = 0)]
	Destroy(DestroyServerRequestArg),

	#[tangram_serialize(id = 1)]
	Get(GetServerRequestArg),

	#[tangram_serialize(id = 2)]
	GetProcesses(GetProcessesServerRequestArg),

	#[tangram_serialize(id = 3)]
	SpawnProcess(SpawnProcessServerRequestArg),

	#[tangram_serialize(id = 5)]
	Start(StartServerRequestArg),

	#[tangram_serialize(id = 4)]
	Stop(StopServerRequestArg),
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct ServerResponse {
	#[tangram_serialize(id = 0)]
	pub error: Option<tg::error::Data>,

	#[tangram_serialize(id = 1)]
	pub id: String,

	#[tangram_serialize(id = 2)]
	pub output: Option<ServerResponseOutput>,
}

#[derive(
	Clone,
	Debug,
	derive_more::TryUnwrap,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum ServerResponseOutput {
	#[tangram_serialize(id = 1)]
	Destroy(DestroyServerResponseOutput),

	#[tangram_serialize(id = 2)]
	Stop(StopServerResponseOutput),
}

#[serde_with::serde_as]
#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct DestroyClientRequestArg {
	#[serde_as(deserialize_as = "crate::sandbox::get::OutputArg")]
	#[tangram_serialize(id = 0)]
	pub data: tg::sandbox::get::Output,

	#[tangram_serialize(id = 1)]
	pub processes: Vec<tg::process::Id>,

	/// The number of the end among the runner's writes of the boot.
	#[serde(default, skip_serializing_if = "tangram_util::serde::is_default")]
	#[tangram_serialize(
		default,
		id = 2,
		skip_serializing_if = "tangram_util::serde::is_default"
	)]
	pub sequence: u64,
}

#[serde_with::serde_as]
#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct DestroyServerRequestArg {
	/// Whether the runner abandons the boot, because the index records that it ended, so that the runner writes nothing more for it.
	#[serde(default, skip_serializing_if = "tangram_util::serde::is_false")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "tangram_util::serde::is_false")]
	pub abandon: bool,

	#[serde_as(deserialize_as = "Option<crate::error::data::ErrorArg>")]
	#[tangram_serialize(id = 0)]
	pub error: Option<tg::error::Data>,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct DestroyClientResponseOutput {
	#[tangram_serialize(id = 0)]
	pub destroyed: bool,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct DestroyServerResponseOutput {}

#[derive(
	Clone,
	Debug,
	Default,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct GetServerRequestArg {}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct GetClientResponseOutput {
	#[tangram_serialize(id = 0)]
	pub data: tg::sandbox::get::Output,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct GetProcessesServerRequestArg {
	#[tangram_serialize(id = 0)]
	pub length: u64,

	#[tangram_serialize(id = 1)]
	pub position: u64,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct GetProcessesClientResponseOutput {
	#[tangram_serialize(id = 0)]
	pub length: u64,

	#[tangram_serialize(id = 1)]
	pub processes: Vec<tg::process::Id>,

	#[tangram_serialize(id = 2)]
	pub status: tg::sandbox::Status,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct SpawnProcessServerRequestArg {
	/// The boot of the sandbox that the spawn is for, which only the sandbox's scheduler sets when it sends the spawn to the boot's runner, which accepts a spawn for a boot that it does not hold and finishes its process as failed.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "Option::is_none")]
	pub boot: Option<u64>,

	#[tangram_serialize(id = 0)]
	pub process: tg::runner::control::Process,

	/// Whether the spawn made the process public, which the runner carries to the process's home in the start of a process whose ID it derives.
	#[serde(default, skip_serializing_if = "tangram_util::serde::is_false")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "tangram_util::serde::is_false")]
	pub public: bool,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct SpawnProcessClientResponseOutput {
	#[tangram_serialize(id = 0)]
	pub lease: tg::process::Lease,

	#[tangram_serialize(id = 1)]
	pub process: tg::process::Id,
}

#[derive(
	Clone,
	Debug,
	Default,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct StartServerRequestArg {}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct StartClientResponseOutput {
	/// The sandbox's data from its holder, which keeps a boot that is starting or started, and whose stopping boot a start follows with the next boot.
	#[tangram_serialize(id = 0)]
	pub data: tg::sandbox::get::Output,
}

#[serde_with::serde_as]
#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct StopClientRequestArg {
	#[serde_as(deserialize_as = "crate::sandbox::get::OutputArg")]
	#[tangram_serialize(id = 0)]
	pub data: tg::sandbox::get::Output,

	#[tangram_serialize(id = 1)]
	pub processes: Vec<tg::process::Id>,

	/// The number of the end among the runner's writes of the boot.
	#[serde(default, skip_serializing_if = "tangram_util::serde::is_default")]
	#[tangram_serialize(
		default,
		id = 2,
		skip_serializing_if = "tangram_util::serde::is_default"
	)]
	pub sequence: u64,
}

#[derive(
	Clone,
	Debug,
	Default,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct StopServerRequestArg {
	/// Whether the runner abandons the boot, because the index records that it ended, so that the runner writes nothing more for it.
	#[serde(default, skip_serializing_if = "tangram_util::serde::is_false")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "tangram_util::serde::is_false")]
	pub abandon: bool,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct StopClientResponseOutput {
	#[tangram_serialize(id = 0)]
	pub stopped: bool,
}

#[derive(
	Clone,
	Debug,
	Default,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct StopServerResponseOutput {}

#[serde_with::serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct Arg {
	/// The resources allocated to this boot by the runner.
	#[serde_as(deserialize_as = "Option<crate::runner::CapacityArg>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 10, skip_serializing_if = "Option::is_none")]
	pub allocation: Option<tg::runner::Capacity>,

	/// The boot of the sandbox that opens the connection.
	#[serde(default, skip_serializing_if = "tangram_util::serde::is_default")]
	#[tangram_serialize(
		default,
		id = 8,
		skip_serializing_if = "tangram_util::serde::is_default"
	)]
	pub boot: u64,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub create: Option<tg::sandbox::create::Arg>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "Option::is_none")]
	pub created_at: Option<i64>,

	#[serde(default, skip_serializing_if = "tg::Principal::is_root")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "tg::Principal::is_root")]
	pub creator: tg::Principal,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Option::is_none")]
	pub id: Option<tg::sandbox::Id>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 4, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::location::Arg>,

	#[serde(default, skip_serializing_if = "tg::Principal::is_root")]
	#[tangram_serialize(default, id = 7, skip_serializing_if = "tg::Principal::is_root")]
	pub owner: tg::Principal,

	/// The proof that the runner that opens the connection derived the sandbox's ID.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 5, skip_serializing_if = "Option::is_none")]
	pub proof: Option<tg::sandbox::id::Proof>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 6, skip_serializing_if = "Option::is_none")]
	pub runner: Option<tg::runner::Id>,

	/// The number of the runner's write of the connection among its writes of the boot, which follows the writes of the boot's scheduler.
	#[serde(default, skip_serializing_if = "tangram_util::serde::is_default")]
	#[tangram_serialize(
		default,
		id = 9,
		skip_serializing_if = "tangram_util::serde::is_default"
	)]
	pub sequence: u64,
}

#[derive(
	Clone,
	derive_more::Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Header {
	#[tangram_serialize(id = 0)]
	pub id: tg::sandbox::Id,

	#[tangram_serialize(id = 1)]
	#[debug(skip)]
	pub token: Option<String>,
}

impl tg::Session {
	pub async fn get_sandbox_control_stream(
		&self,
		arg: tg::sandbox::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::sandbox::control::ClientMessage>>,
	) -> tg::Result<
		ControlFlow<
			(
				tg::sandbox::control::Header,
				impl futures::Stream<Item = tg::Result<tg::sandbox::control::ServerMessage>>
				+ Send
				+ 'static
				+ use<>,
			),
			tg::Error,
		>,
	> {
		let method = http::Method::POST;
		let uri = Uri::builder().path("/sandboxes/control").build().unwrap();
		let max_frame_size = self.client().sync.max_frame_size;
		let body = crate::frame::encode(stream, max_frame_size);

		// Send the arg in the body, since a query cannot represent an empty create.
		let request = http::request::Builder::default()
			.method(method)
			.uri(uri)
			.header(http::header::ACCEPT, TANGRAM_CONTENT_TYPE)
			.header(http::header::CONTENT_TYPE, TANGRAM_CONTENT_TYPE)
			.header(tangram_http::body::arg::HEADER, "true");
		let request = if let Some(id) = &arg.id {
			request.extension(crate::http::Affinity::Sandbox(id.clone()))
		} else {
			request
		};
		let request = request
			.arg_with_tangram(&arg, body)
			.map_err(|error| tg::error!(!error, "failed to serialize the arg"))?
			.unwrap();
		let response = match self
			.send_attempt(request)
			.await
			.map_err(|error| tg::error!(!error, "failed to send the request"))?
		{
			ControlFlow::Break(response) => response,
			ControlFlow::Continue(error) => {
				let error = tg::error!(!error, "failed to send the request");
				return Ok(ControlFlow::Continue(error));
			},
		};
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
		if content_type != Some(TANGRAM_CONTENT_TYPE.parse().unwrap()) {
			return Err(tg::error!(?content_type, "invalid content type"));
		}

		// Decode the response, which ends early if the connection is lost.
		let Some((header, stream)) = crate::frame::decode_with_header(
			response.into_body(),
			self.client().http.max_header_length,
			max_frame_size,
		)
		.await?
		else {
			let error = tg::error!("the sandbox control stream ended before its header");
			return Ok(ControlFlow::Continue(error));
		};

		Ok(ControlFlow::Break((header, stream)))
	}
}

impl TryFrom<ClientMessage> for tangram_http::sse::Event {
	type Error = tg::Error;

	fn try_from(value: ClientMessage) -> Result<Self, Self::Error> {
		let event = match value {
			ClientMessage::Ack(ack) => {
				let data = serde_json::to_string(&ack)
					.map_err(|error| tg::error!(!error, "failed to serialize the message"))?;
				tangram_http::sse::Event {
					data,
					event: Some("ack".to_owned()),
					..Default::default()
				}
			},
			ClientMessage::Notification(notification) => {
				let data = serde_json::to_string(&notification)
					.map_err(|error| tg::error!(!error, "failed to serialize the message"))?;
				tangram_http::sse::Event {
					data,
					event: Some("notification".to_owned()),
					..Default::default()
				}
			},
			ClientMessage::Request(request) => {
				let data = serde_json::to_string(&request)
					.map_err(|error| tg::error!(!error, "failed to serialize the message"))?;
				tangram_http::sse::Event {
					data,
					event: Some("request".to_owned()),
					..Default::default()
				}
			},
			ClientMessage::Response(response) => {
				let data = serde_json::to_string(&response)
					.map_err(|error| tg::error!(!error, "failed to serialize the message"))?;
				tangram_http::sse::Event {
					data,
					event: Some("response".to_owned()),
					..Default::default()
				}
			},
		};
		Ok(event)
	}
}

impl TryFrom<tangram_http::sse::Event> for ClientMessage {
	type Error = tg::Error;

	fn try_from(value: tangram_http::sse::Event) -> tg::Result<Self> {
		match value.event.as_deref() {
			Some("ack") => {
				let ack = serde_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Ok(Self::Ack(ack))
			},
			Some("notification") => {
				let notification = serde_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Ok(Self::Notification(notification))
			},
			Some("request") => {
				let request = serde_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Ok(Self::Request(request))
			},
			Some("response") => {
				let response = serde_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Ok(Self::Response(response))
			},
			Some("error") => {
				let error = serde_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Err(error)
			},
			_ => Err(tg::error!("invalid message")),
		}
	}
}

impl TryFrom<ServerMessage> for tangram_http::sse::Event {
	type Error = tg::Error;

	fn try_from(value: ServerMessage) -> Result<Self, Self::Error> {
		let event = match value {
			ServerMessage::Request(request) => {
				let data = serde_json::to_string(&request)
					.map_err(|error| tg::error!(!error, "failed to serialize the message"))?;
				tangram_http::sse::Event {
					data,
					event: Some("request".to_owned()),
					..Default::default()
				}
			},
			ServerMessage::Ack(ack) => {
				let data = serde_json::to_string(&ack)
					.map_err(|error| tg::error!(!error, "failed to serialize the message"))?;
				tangram_http::sse::Event {
					data,
					event: Some("ack".to_owned()),
					..Default::default()
				}
			},
			ServerMessage::Notification(notification) => {
				let data = serde_json::to_string(&notification)
					.map_err(|error| tg::error!(!error, "failed to serialize the message"))?;
				tangram_http::sse::Event {
					data,
					event: Some("notification".to_owned()),
					..Default::default()
				}
			},
			ServerMessage::Response(response) => {
				let data = serde_json::to_string(&response)
					.map_err(|error| tg::error!(!error, "failed to serialize the message"))?;
				tangram_http::sse::Event {
					data,
					event: Some("response".to_owned()),
					..Default::default()
				}
			},
		};
		Ok(event)
	}
}

impl TryFrom<tangram_http::sse::Event> for ServerMessage {
	type Error = tg::Error;

	fn try_from(value: tangram_http::sse::Event) -> tg::Result<Self> {
		match value.event.as_deref() {
			Some("ack") => {
				let ack = serde_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Ok(Self::Ack(ack))
			},
			Some("notification") => {
				let notification = serde_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Ok(Self::Notification(notification))
			},
			Some("request") => {
				let request = serde_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Ok(Self::Request(request))
			},
			Some("response") => {
				let response = serde_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Ok(Self::Response(response))
			},
			Some("error") => {
				let error = serde_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Err(error)
			},
			_ => Err(tg::error!("invalid message")),
		}
	}
}
