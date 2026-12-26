pub const VERSION: &str = "2.0";

#[derive(Debug, deser::Deserialize, deser::Serialize)]
#[deser(untagged)]
pub enum Message {
	Request(Request),
	Response(Response),
	Notification(Notification),
}

#[derive(Debug, deser::Deserialize, deser::Serialize)]
#[deser(untagged)]
pub enum Id {
	String(String),
	I32(i32),
}

#[derive(Debug, deser::Deserialize, deser::Serialize)]
pub struct Request {
	pub jsonrpc: String,
	pub id: Id,
	pub method: String,
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[deser(as = Option<deser_serde::Serde>)]
	pub params: Option<serde_json::Value>,
}

#[derive(Debug, deser::Deserialize, deser::Serialize)]
pub struct Response {
	pub jsonrpc: String,
	pub id: Id,
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[deser(as = Option<deser_serde::Serde>)]
	pub result: Option<serde_json::Value>,
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub error: Option<ResponseError>,
}

#[derive(Debug, deser::Deserialize, deser::Serialize)]
pub struct ResponseError {
	pub code: ResponseErrorCode,
	pub message: String,
}

#[derive(Clone, Copy, Debug, derive_more::TryFrom, deser::Deserialize, deser::Serialize)]
#[deser(deserialize_as = deser::adapters::TryFromInto<i64>, serialize_as = deser::adapters::FromInto<i64>)]
#[try_from(repr)]
#[repr(i64)]
pub enum ResponseErrorCode {
	// The following error codes are defined by JSON-RPC.
	ParseError = -32700,
	InvalidRequest = -32600,
	MethodNotFound = -32601,
	InvalidParams = -32602,
	InternalError = -32603,

	// The following error codes are defined by the language server protocol.
	ServerNotInitialized = -32002,
	UnknownErrorCode = -32001,
	RequestFailed = -32803,
	ServerCancelled = -32802,
	ContentModified = -32801,
	RequestCancelled = -32800,
}

#[derive(Debug, deser::Deserialize, deser::Serialize)]
pub struct Notification {
	pub jsonrpc: String,
	pub method: String,
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[deser(as = Option<deser_serde::Serde>)]
	pub params: Option<serde_json::Value>,
}

impl From<ResponseErrorCode> for i64 {
	fn from(value: ResponseErrorCode) -> Self {
		value as Self
	}
}
