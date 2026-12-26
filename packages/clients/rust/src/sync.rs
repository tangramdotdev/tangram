use {
	crate::prelude::*,
	bytes::Bytes,
	futures::{prelude::*, stream::BoxStream},
	serde_with::{DisplayFromStr, PickFirst, serde_as},
	std::ops::ControlFlow,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
	tangram_uri::Uri,
	tangram_util::serde::{
		BytesBase64, CommaSeparatedString, is_default, is_false, is_true, return_true,
	},
};

#[cfg(test)]
mod tests;

pub const REGION_SECRET_HEADER: &str = "x-tangram-region-secret";

pub const CONTENT_TYPE: &str = "application/vnd.tangram.sync";

/// A sync nonce in the namespace of the principal that opened the sync.
#[derive(
	Clone,
	Debug,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	derive_more::Display,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[display("{principal}.{nonce}")]
pub struct Key {
	#[tangram_serialize(id = 0)]
	pub nonce: tg::Nonce,

	#[tangram_serialize(id = 1)]
	pub principal: tg::Principal,
}

#[derive(Clone, Copy, Debug)]
pub struct Config {
	pub max_frame_size: u64,
}

#[serde_as]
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
	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(id = 0, default, skip_serializing_if = "is_default")]
	pub ancestors: tg::node::AncestorsPull,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(id = 1, default, skip_serializing_if = "is_false")]
	pub eager: bool,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(id = 2, default, skip_serializing_if = "is_false")]
	pub force: bool,

	/// The roots to get.
	#[deser(deserialize_as = deser::adapters::PickFirst<(_, deser::adapters::Separated<',', deser::adapters::DisplayFromStr>)>)]
	#[serde_as(deserialize_as = "PickFirst<(_, CommaSeparatedString)>")]
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[tangram_serialize(id = 3, default, skip_serializing_if = "Vec::is_empty")]
	pub get: Vec<Root<tg::node::Arg<tg::Selector<tg::Id>>>>,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(id = 4, default, skip_serializing_if = "is_false")]
	pub group_children: bool,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 5, default, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::location::Arg>,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(id = 6, default, skip_serializing_if = "is_false")]
	pub metadata: bool,

	#[tangram_serialize(id = 15)]
	pub nonce: tg::Nonce,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(id = 7, default, skip_serializing_if = "is_false")]
	pub organization_children: bool,

	/// The location of the peer, which the put side does not get nodes from.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 18, default, skip_serializing_if = "Option::is_none")]
	pub peer: Option<tg::Location>,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(id = 20, default, skip_serializing_if = "is_false")]
	pub public: bool,

	/// The roots to put.
	#[deser(deserialize_as = deser::adapters::PickFirst<(_, deser::adapters::Separated<',', deser::adapters::DisplayFromStr>)>)]
	#[serde_as(deserialize_as = "PickFirst<(_, CommaSeparatedString)>")]
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[tangram_serialize(id = 13, default, skip_serializing_if = "Vec::is_empty")]
	pub put: Vec<Root<tg::node::Arg>>,

	/// The roots.
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[tangram_serialize(id = 19, default, skip_serializing_if = "Vec::is_empty")]
	pub roots: Vec<tg::node::Arg<tg::Selector<tg::Id>>>,

	/// The runner submitting roots on behalf of its processes and sandboxes.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 21, default, skip_serializing_if = "Option::is_none")]
	pub runner: Option<tg::runner::Id>,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(id = 14, default, skip_serializing_if = "is_false")]
	pub sandbox_processes: bool,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(id = 16, default, skip_serializing_if = "is_false")]
	pub tag_targets: bool,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(id = 17, default, skip_serializing_if = "is_false")]
	pub user_children: bool,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Root<T> {
	/// The goal for an object or process, or for processes reached through another kind of root.
	#[tangram_serialize(id = 0)]
	pub availability: tg::Availability,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 1, default, skip_serializing_if = "Option::is_none")]
	pub kind: Option<PushKind>,

	#[tangram_serialize(id = 2)]
	pub node: T,

	/// Use the session principal when omitted.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 3, default, skip_serializing_if = "Option::is_none")]
	pub principal: Option<tg::Principal>,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(id = 4, default, skip_serializing_if = "is_default")]
	pub priority: Priority,

	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(id = 5, default, skip_serializing_if = "is_false")]
	pub public: bool,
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
	pub nonce: tg::Nonce,
}

#[derive(
	Clone,
	Debug,
	derive_more::TryUnwrap,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(content = "value", rename_all = "snake_case", tag = "kind")]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum Message {
	#[tangram_serialize(id = 2)]
	End,

	#[tangram_serialize(id = 0)]
	Get(GetMessage),

	#[tangram_serialize(id = 1)]
	Put(PutMessage),
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(content = "value", rename_all = "snake_case", tag = "kind")]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum GetMessage {
	#[tangram_serialize(id = 1)]
	Available(GetAvailableMessage),

	#[tangram_serialize(id = 3)]
	End,

	#[tangram_serialize(id = 0)]
	Node(GetNodeMessage),

	#[tangram_serialize(id = 4)]
	Output(GetOutputMessage),

	#[tangram_serialize(id = 2)]
	Progress(ProgressMessage),
	#[tangram_serialize(id = 6)]
	Prioritize(GetPrioritizeMessage),
	#[tangram_serialize(id = 5)]
	Root(GetRootMessage),
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct GetPrioritizeMessage {
	#[tangram_serialize(id = 0)]
	pub id: tg::Id,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "Option::is_none")]
	pub kind: Option<PushKind>,

	#[tangram_serialize(id = 3)]
	pub priority: Priority,

	#[tangram_serialize(id = 1)]
	pub subject: tg::authorization::Subject,
}
#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct GetRootMessage {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub error: Option<tg::error::Data>,
	#[tangram_serialize(id = 1)]
	pub sequence: u64,
}
#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct PutRootMessage {
	#[tangram_serialize(id = 0)]
	pub availability: tg::object::Availability,
	#[tangram_serialize(id = 1)]
	pub id: tg::object::Id,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "Option::is_none")]
	pub kind: Option<PushKind>,

	#[tangram_serialize(id = 3)]
	pub principal: tg::Principal,
	#[tangram_serialize(id = 4)]
	pub priority: Priority,
	#[tangram_serialize(id = 5)]
	pub public: bool,
	#[tangram_serialize(id = 6)]
	pub sequence: u64,
}
#[derive(
	Clone,
	Copy,
	Debug,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum PushKind {
	#[tangram_serialize(id = 0)]
	ScheduledCommand,
	#[tangram_serialize(id = 1)]
	ScheduledOutcome,
	#[tangram_serialize(id = 2)]
	ShortcutOutcome,
	#[tangram_serialize(id = 3)]
	ShortcutCommand,
}
#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct GetNodeMessage {
	#[deser(default = return_true(), skip_serializing_if = is_true)]
	#[serde(default = "return_true", skip_serializing_if = "is_true")]
	#[tangram_serialize(default = "return_true", id = 3, skip_serializing_if = "is_true")]
	pub descendants: bool,

	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "is_false")]
	pub eager: bool,
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 6, skip_serializing_if = "Option::is_none")]
	pub kind: Option<PushKind>,

	#[deser(default, skip_serializing_if = Priority::is_normal)]
	#[serde(default, skip_serializing_if = "Priority::is_normal")]
	#[tangram_serialize(default, id = 4, skip_serializing_if = "Priority::is_normal")]
	pub priority: Priority,

	/// The goal for this process or for processes reached through this node.
	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 7, skip_serializing_if = "is_default")]
	pub process: tg::process::Availability,

	#[tangram_serialize(id = 0)]
	pub selector: tg::Selector<tg::Id>,
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 5, skip_serializing_if = "Option::is_none")]
	pub subject: Option<tg::authorization::Subject>,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum Priority {
	#[tangram_serialize(id = 1)]
	High,

	#[default]
	#[tangram_serialize(id = 0)]
	Normal,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(content = "value", rename_all = "snake_case", tag = "kind")]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum GetAvailableMessage {
	#[tangram_serialize(id = 0)]
	Object(GetAvailableObjectMessage),

	#[tangram_serialize(id = 1)]
	Process(GetAvailableProcessMessage),
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct GetAvailableObjectMessage {
	#[tangram_serialize(id = 2)]
	pub availability: tg::object::Availability,

	#[tangram_serialize(id = 0)]
	pub id: tg::object::Id,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "Option::is_none")]
	pub subject: Option<tg::authorization::Subject>,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct GetAvailableProcessMessage {
	#[tangram_serialize(id = 1)]
	pub availability: tg::process::Availability,

	#[tangram_serialize(id = 0)]
	pub id: tg::process::Id,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct GetOutputMessage {
	#[tangram_serialize(id = 0)]
	pub nodes: Vec<tg::Id>,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(content = "value", rename_all = "snake_case", tag = "kind")]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum PutMessage {
	#[tangram_serialize(id = 3)]
	End,

	/// Finish announcing roots, even when all roots were supplied in the arg.
	#[tangram_serialize(id = 6)]
	EndRoots,

	#[tangram_serialize(id = 1)]
	Missing(PutMissingMessage),

	#[tangram_serialize(id = 0)]
	Node(PutNodeMessage),

	#[tangram_serialize(id = 4)]
	Pending(tg::Id),

	#[tangram_serialize(id = 2)]
	Progress(ProgressMessage),

	#[tangram_serialize(id = 5)]
	Root(PutRootMessage),
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(content = "value", rename_all = "snake_case", tag = "kind")]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum PutNodeMessage {
	#[tangram_serialize(id = 0)]
	Group(PutNodeGroupMessage),

	#[tangram_serialize(id = 1)]
	Object(PutNodeObjectMessage),

	#[tangram_serialize(id = 2)]
	Organization(PutNodeOrganizationMessage),

	#[tangram_serialize(id = 3)]
	Process(PutNodeProcessMessage),

	#[tangram_serialize(id = 4)]
	Sandbox(PutNodeSandboxMessage),

	#[tangram_serialize(id = 7)]
	Secret(PutNodeSecretMessage),

	#[tangram_serialize(id = 5)]
	Tag(PutNodeTagMessage),

	#[tangram_serialize(id = 6)]
	User(PutNodeUserMessage),
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct PutNodeGroupMessage {
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[tangram_serialize(default, id = 4, skip_serializing_if = "Vec::is_empty")]
	pub children: Vec<tg::Id>,

	#[tangram_serialize(id = 0)]
	pub id: tg::group::Id,

	#[tangram_serialize(id = 1)]
	pub name: String,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "Option::is_none")]
	pub parent: Option<tg::Id>,

	#[tangram_serialize(id = 3)]
	pub specifier: tg::Specifier,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct PutNodeObjectMessage {
	#[tangram_serialize(id = 1)]
	#[deser(as = deser::adapters::Base64)]
	#[serde_as(as = "BytesBase64")]
	pub bytes: Bytes,

	#[tangram_serialize(id = 0)]
	pub id: tg::object::Id,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "Option::is_none")]
	pub metadata: Option<tg::object::Metadata>,
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Option::is_none")]
	pub permissions: Option<tg::authorization::permission::object::Set>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 4, skip_serializing_if = "Option::is_none")]
	pub subject: Option<tg::authorization::Subject>,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct PutNodeOrganizationMessage {
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Vec::is_empty")]
	pub children: Vec<tg::Id>,

	#[tangram_serialize(id = 0)]
	pub id: tg::organization::Id,

	#[tangram_serialize(id = 1)]
	pub name: String,

	#[tangram_serialize(id = 2)]
	pub specifier: tg::Specifier,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct PutNodeProcessMessage {
	#[tangram_serialize(id = 1)]
	#[deser(as = deser::adapters::Base64)]
	#[serde_as(as = "BytesBase64")]
	pub bytes: Bytes,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Option::is_none")]
	pub children: Option<Vec<tg::process::data::Child>>,

	#[tangram_serialize(id = 0)]
	pub id: tg::process::Id,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "Option::is_none")]
	pub metadata: Option<tg::process::Metadata>,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct PutNodeSandboxMessage {
	#[tangram_serialize(id = 0)]
	pub created_at: i64,

	#[tangram_serialize(id = 1)]
	pub data: tg::sandbox::get::Output,

	#[tangram_serialize(id = 2)]
	pub id: tg::sandbox::Id,

	#[tangram_serialize(id = 3)]
	pub processes: Vec<tg::process::Id>,
}

#[derive(
	Clone,
	derive_more::Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct PutNodeSecretMessage {
	#[tangram_serialize(id = 0)]
	pub id: tg::secret::Id,

	#[tangram_serialize(id = 1)]
	pub name: String,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "Option::is_none")]
	pub parent: Option<tg::Id>,

	#[tangram_serialize(id = 3)]
	pub specifier: tg::Specifier,

	#[debug(skip)]
	#[tangram_serialize(id = 4)]
	pub value: String,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct PutNodeTagMessage {
	#[tangram_serialize(id = 0)]
	pub id: tg::tag::Id,

	#[tangram_serialize(id = 2)]
	pub name: String,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Option::is_none")]
	pub parent: Option<tg::Id>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 7, skip_serializing_if = "Option::is_none")]
	pub permissions: Option<Vec<tg::authorization::Permission>>,

	#[tangram_serialize(id = 4)]
	pub specifier: tg::Specifier,

	#[tangram_serialize(id = 1)]
	pub target: tg::Id,

	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(default, id = 6, skip_serializing_if = "is_false")]
	pub target_included: bool,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct PutNodeUserMessage {
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[tangram_serialize(default, id = 4, skip_serializing_if = "Vec::is_empty")]
	pub children: Vec<tg::Id>,

	#[tangram_serialize(id = 0)]
	pub emails: Vec<String>,

	#[tangram_serialize(id = 1)]
	pub id: tg::user::Id,

	#[tangram_serialize(id = 2)]
	pub name: String,

	#[tangram_serialize(id = 3)]
	pub specifier: tg::Specifier,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct PutMissingMessage {
	/// The ancestors of the missing object in order from the root, excluding the object.
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Vec::is_empty")]
	pub ancestors: Vec<tg::Id>,

	#[tangram_serialize(id = 0)]
	pub selector: tg::Selector<tg::Id>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "Option::is_none")]
	pub subject: Option<tg::authorization::Subject>,
}

#[derive(
	Clone,
	Debug,
	Default,
	Eq,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct ProgressMessage {
	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "is_default")]
	pub skipped: ProgressMessageAmounts,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "is_default")]
	pub transferred: ProgressMessageAmounts,
}

#[derive(
	Clone,
	Debug,
	Default,
	Eq,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct ProgressMessageAmounts {
	#[deser(default, skip_serializing_if = num::Zero::is_zero)]
	#[serde(default, skip_serializing_if = "num::Zero::is_zero")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "num::Zero::is_zero")]
	pub bytes: u64,

	#[deser(default, skip_serializing_if = num::Zero::is_zero)]
	#[serde(default, skip_serializing_if = "num::Zero::is_zero")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "num::Zero::is_zero")]
	pub groups: u64,

	#[deser(default, skip_serializing_if = num::Zero::is_zero)]
	#[serde(default, skip_serializing_if = "num::Zero::is_zero")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "num::Zero::is_zero")]
	pub objects: u64,

	#[deser(default, skip_serializing_if = num::Zero::is_zero)]
	#[serde(default, skip_serializing_if = "num::Zero::is_zero")]
	#[tangram_serialize(default, id = 4, skip_serializing_if = "num::Zero::is_zero")]
	pub organizations: u64,

	#[deser(default, skip_serializing_if = num::Zero::is_zero)]
	#[serde(default, skip_serializing_if = "num::Zero::is_zero")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "num::Zero::is_zero")]
	pub processes: u64,

	#[deser(default, skip_serializing_if = num::Zero::is_zero)]
	#[serde(default, skip_serializing_if = "num::Zero::is_zero")]
	#[tangram_serialize(default, id = 5, skip_serializing_if = "num::Zero::is_zero")]
	pub sandboxes: u64,

	#[deser(default, skip_serializing_if = num::Zero::is_zero)]
	#[serde(default, skip_serializing_if = "num::Zero::is_zero")]
	#[tangram_serialize(default, id = 8, skip_serializing_if = "num::Zero::is_zero")]
	pub secrets: u64,

	#[deser(default, skip_serializing_if = num::Zero::is_zero)]
	#[serde(default, skip_serializing_if = "num::Zero::is_zero")]
	#[tangram_serialize(default, id = 6, skip_serializing_if = "num::Zero::is_zero")]
	pub tags: u64,

	#[deser(default, skip_serializing_if = num::Zero::is_zero)]
	#[serde(default, skip_serializing_if = "num::Zero::is_zero")]
	#[tangram_serialize(default, id = 7, skip_serializing_if = "num::Zero::is_zero")]
	pub users: u64,
}

impl Arg {
	/// Write the arg for a remote that the sync is forwarded to, omitting the peer, which the remote cannot name.
	#[must_use]
	pub fn for_remote(mut self, remote: &tg::location::Remote) -> Self {
		let local = tg::location::Local {
			region: remote.region.clone(),
		};
		self.location = Some(tg::Location::Local(local).into());
		self.peer = None;
		self
	}
}

pub trait RootNode {
	fn is_object(&self) -> bool;
}

impl<T: RootNode> Root<T> {
	#[must_use]
	pub fn new(node: T) -> Self {
		Self::with_process_availability(node, tg::process::Availability::default())
	}

	#[must_use]
	pub fn with_process_availability(node: T, process: tg::process::Availability) -> Self {
		let availability = if node.is_object() {
			tg::Availability::Object(tg::object::Availability { subtree: true })
		} else {
			tg::Availability::Process(process)
		};
		Self {
			availability,
			kind: None,
			node,
			principal: None,
			priority: Priority::Normal,
			public: false,
		}
	}
}

impl Priority {
	#[must_use]
	pub fn is_high(&self) -> bool {
		matches!(self, Self::High)
	}

	#[must_use]
	pub fn is_normal(&self) -> bool {
		matches!(self, Self::Normal)
	}
}

impl tg::Session {
	pub async fn sync(
		&self,
		arg: tg::sync::Arg,
		stream: BoxStream<'static, tg::Result<tg::sync::Message>>,
	) -> tg::Result<
		ControlFlow<
			(
				tg::sync::Header,
				impl Stream<Item = tg::Result<tg::sync::Message>> + Send + use<>,
			),
			tg::Error,
		>,
	> {
		self.sync_with_region_secret(arg, None, stream).await
	}

	pub async fn sync_with_region_secret(
		&self,
		arg: tg::sync::Arg,
		region_secret: Option<&str>,
		stream: BoxStream<'static, tg::Result<tg::sync::Message>>,
	) -> tg::Result<
		ControlFlow<
			(
				tg::sync::Header,
				impl Stream<Item = tg::Result<tg::sync::Message>> + Send + use<>,
			),
			tg::Error,
		>,
	> {
		let max_frame_size = self.client().sync.max_frame_size;
		let method = http::Method::POST;
		let uri = Uri::builder().path("/sync").build().unwrap();

		// Create the body.
		let body = crate::frame::encode(stream, max_frame_size);

		// Send the request.
		let mut request = http::request::Builder::default();
		request = request
			.method(method)
			.uri(uri)
			.header(http::header::ACCEPT, tg::sync::CONTENT_TYPE.to_string())
			.header(
				http::header::CONTENT_TYPE,
				tg::sync::CONTENT_TYPE.to_string(),
			);

		if let Some(secret) = region_secret {
			if !matches!(self.client().url().scheme(), Some("https" | "http+unix")) {
				return Err(tg::error!(
					"expected HTTPS or a Unix socket for the region sync"
				));
			}
			let mut value = http::HeaderValue::from_str(secret)
				.map_err(|error| tg::error!(!error, "invalid region secret"))?;
			value.set_sensitive(true);
			request = request.header(REGION_SECRET_HEADER, value);
		}

		// Keep nested roots intact when their availability serializes as empty records.
		if !arg.get.is_empty() || !arg.put.is_empty() {
			request = request.header(tangram_http::body::arg::HEADER, "true");
		}

		// Use the same connection for a command sync and its attach.
		request = request.extension(crate::http::Affinity::Nonce(arg.nonce));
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

		// Validate the response content type.
		let content_type = response
			.parse_header::<mime::Mime, _>(http::header::CONTENT_TYPE)
			.transpose()?;
		if content_type != Some(tg::sync::CONTENT_TYPE.parse().unwrap()) {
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
			let error = tg::error!("the sync stream ended before its header");
			return Ok(ControlFlow::Continue(error));
		};

		Ok(ControlFlow::Break((header, stream)))
	}
}

impl RootNode for tg::node::Arg {
	fn is_object(&self) -> bool {
		self.node.kind().is_object()
	}
}

impl RootNode for tg::node::Arg<tg::Selector<tg::Id>> {
	fn is_object(&self) -> bool {
		matches!(&self.node, tg::Selector::Id(id) if id.kind().is_object())
	}
}

impl<T: std::str::FromStr> std::str::FromStr for Root<tg::node::Arg<T>>
where
	tg::node::Arg<T>: RootNode,
{
	type Err = T::Err;

	fn from_str(value: &str) -> Result<Self, Self::Err> {
		value.parse().map(tg::node::Arg::with_node).map(Self::new)
	}
}

impl TryFrom<Message> for tangram_http::sse::Event {
	type Error = tg::Error;

	fn try_from(message: Message) -> tg::Result<Self> {
		let (event, data) = match message {
			Message::End => ("end", deser_json::to_string(&())),
			Message::Get(message) => ("get", deser_json::to_string(&message)),
			Message::Put(message) => ("put", deser_json::to_string(&message)),
		};
		let data =
			data.map_err(|error| tg::error!(!error, "failed to serialize the sync message"))?;
		let event = Some(event.to_owned());
		let event = Self {
			data,
			event,
			..Default::default()
		};

		Ok(event)
	}
}

impl TryFrom<tangram_http::sse::Event> for Message {
	type Error = tg::Error;

	fn try_from(event: tangram_http::sse::Event) -> tg::Result<Self> {
		let message = match event.event.as_deref() {
			Some("end") => deser_json::from_str::<()>(&event.data).map(|()| Self::End),
			Some("error") => {
				let error: tg::Either<tg::error::Data, tg::error::Id> =
					deser_json::from_str(&event.data).map_err(|error| {
						tg::error!(!error, "failed to deserialize the sync error")
					})?;
				return Err(error.try_into()?);
			},
			Some("get") => deser_json::from_str(&event.data).map(Self::Get),
			Some("put") => deser_json::from_str(&event.data).map(Self::Put),
			_ => return Err(tg::error!("invalid sync message")),
		}
		.map_err(|error| tg::error!(!error, "failed to deserialize the sync message"))?;

		Ok(message)
	}
}

impl Default for Config {
	fn default() -> Self {
		Self {
			max_frame_size: 64 * 1024 * 1024,
		}
	}
}
