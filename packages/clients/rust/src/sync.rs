use {
	crate::prelude::*,
	bytes::Bytes,
	futures::{prelude::*, stream::BoxStream},
	serde_with::{DisplayFromStr, PickFirst, serde_as},
	std::{collections::BTreeMap, ops::ControlFlow},
	tangram_http::{request::builder::Ext as _, response::Ext as _},
	tangram_uri::Uri,
	tangram_util::serde::{
		BytesBase64, CommaSeparatedString, is_default, is_false, is_true, return_true,
	},
};

#[cfg(test)]
mod tests;

pub use self::{id::Id, join::Join};

pub mod id;
pub mod join;
pub mod service;

pub const CONTENT_TYPE: &str = "application/vnd.tangram.sync";

#[derive(Clone, Copy, Debug)]
pub struct Config {
	pub max_frame_size: u64,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Arg {
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(id = 0, default, skip_serializing_if = "is_default")]
	pub ancestors: tg::node::AncestorsPull,

	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(id = 1, default, skip_serializing_if = "is_false")]
	pub eager: bool,

	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(id = 2, default, skip_serializing_if = "is_false")]
	pub force: bool,

	/// The roots to get, with peer tokens in each referent.
	#[serde_as(deserialize_as = "PickFirst<(_, CommaSeparatedString)>")]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[tangram_serialize(id = 3, default, skip_serializing_if = "Vec::is_empty")]
	pub get: Vec<Root<tg::Referent<tg::Selector<tg::Id>>>>,

	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(id = 4, default, skip_serializing_if = "is_false")]
	pub group_children: bool,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 5, default, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::location::Arg>,

	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(id = 6, default, skip_serializing_if = "is_false")]
	pub metadata: bool,

	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(id = 7, default, skip_serializing_if = "is_false")]
	pub organization_children: bool,

	/// The location of the peer, which the put side does not get nodes from.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 18, default, skip_serializing_if = "Option::is_none")]
	pub peer: Option<tg::Location>,

	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(id = 20, default, skip_serializing_if = "is_false")]
	pub public: bool,

	/// The roots to put.
	#[serde_as(deserialize_as = "PickFirst<(_, CommaSeparatedString)>")]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[tangram_serialize(id = 13, default, skip_serializing_if = "Vec::is_empty")]
	pub put: Vec<Root<tg::Id>>,

	/// The roots, with the tokens that this side checks or sends when it gets nodes from other locations.
	#[serde_as(as = "CommaSeparatedString")]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[tangram_serialize(id = 19, default, skip_serializing_if = "Vec::is_empty")]
	pub roots: Vec<tg::Referent<tg::Selector<tg::Id>>>,

	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(id = 14, default, skip_serializing_if = "is_false")]
	pub sandbox_processes: bool,

	/// The sync that this sync joins.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 15, default, skip_serializing_if = "Option::is_none")]
	pub sync: Option<tg::sync::Join>,

	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(id = 16, default, skip_serializing_if = "is_false")]
	pub tag_targets: bool,

	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(id = 17, default, skip_serializing_if = "is_false")]
	pub user_children: bool,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Root<T> {
	/// The goal for an object or process, or for processes reached through another kind of root.
	#[tangram_serialize(id = 0)]
	pub availability: tg::Availability,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 1, default, skip_serializing_if = "Option::is_none")]
	pub kind: Option<PushKind>,

	#[tangram_serialize(id = 2)]
	pub node: T,

	/// Use the session principal when omitted.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 3, default, skip_serializing_if = "Option::is_none")]
	pub principal: Option<tg::Principal>,

	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(id = 4, default, skip_serializing_if = "is_default")]
	pub priority: Priority,

	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(id = 5, default, skip_serializing_if = "is_false")]
	pub public: bool,

	/// The tokens to check locally for this root.
	#[serde(default, skip_serializing_if = "tg::authorization::Tokens::is_empty")]
	#[tangram_serialize(
		id = 6,
		default,
		skip_serializing_if = "tg::authorization::Tokens::is_empty"
	)]
	pub tokens: tg::authorization::Tokens,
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
pub struct Header {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 0, default, skip_serializing_if = "Option::is_none")]
	pub sync: Option<tg::Referent<tg::sync::Id>>,

	#[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
	#[tangram_serialize(id = 1, default, skip_serializing_if = "BTreeMap::is_empty")]
	pub tokens: BTreeMap<tg::Id, tg::authorization::Token>,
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
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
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
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct GetPrioritizeMessage {
	#[tangram_serialize(id = 0)]
	pub id: tg::Id,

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
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct GetRootMessage {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub error: Option<tg::error::Data>,
	#[tangram_serialize(id = 1)]
	pub sequence: u64,
}
#[derive(
	Clone,
	Debug,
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
	#[tangram_serialize(id = 7)]
	pub tokens: tg::authorization::Tokens,
}
#[derive(
	Clone,
	Copy,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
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
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct GetNodeMessage {
	#[serde(default = "return_true", skip_serializing_if = "is_true")]
	#[tangram_serialize(default = "return_true", id = 3, skip_serializing_if = "is_true")]
	pub descendants: bool,

	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "is_false")]
	pub eager: bool,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 6, skip_serializing_if = "Option::is_none")]
	pub kind: Option<PushKind>,

	#[serde(default, skip_serializing_if = "Priority::is_normal")]
	#[tangram_serialize(default, id = 4, skip_serializing_if = "Priority::is_normal")]
	pub priority: Priority,

	/// The goal for this process or for processes reached through this node.
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 7, skip_serializing_if = "is_default")]
	pub process: tg::process::Availability,

	#[tangram_serialize(id = 0)]
	pub selector: tg::Selector<tg::Id>,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 5, skip_serializing_if = "Option::is_none")]
	pub subject: Option<tg::authorization::Subject>,

	#[serde(default, skip_serializing_if = "tg::authorization::Tokens::is_empty")]
	#[tangram_serialize(
		default,
		id = 2,
		skip_serializing_if = "tg::authorization::Tokens::is_empty"
	)]
	pub tokens: tg::authorization::Tokens,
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
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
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
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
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
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct GetAvailableObjectMessage {
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "is_false")]
	pub node_only: bool,

	#[tangram_serialize(id = 0)]
	pub id: tg::object::Id,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "Option::is_none")]
	pub subject: Option<tg::authorization::Subject>,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct GetAvailableProcessMessage {
	#[tangram_serialize(id = 0)]
	pub id: tg::process::Id,

	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "is_false")]
	pub node_command_available: bool,

	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(default, id = 8, skip_serializing_if = "is_false")]
	pub node_error_available: bool,

	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "is_false")]
	pub node_log_available: bool,

	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "is_false")]
	pub node_output_available: bool,

	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(default, id = 7, skip_serializing_if = "is_false")]
	pub subtree_available: bool,

	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(default, id = 4, skip_serializing_if = "is_false")]
	pub subtree_command_available: bool,

	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(default, id = 9, skip_serializing_if = "is_false")]
	pub subtree_error_available: bool,

	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(default, id = 5, skip_serializing_if = "is_false")]
	pub subtree_log_available: bool,

	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(default, id = 6, skip_serializing_if = "is_false")]
	pub subtree_output_available: bool,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct GetOutputMessage {
	#[tangram_serialize(id = 0)]
	pub nodes: Vec<tg::Referent<tg::Id>>,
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
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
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
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct PutNodeGroupMessage {
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[tangram_serialize(default, id = 4, skip_serializing_if = "Vec::is_empty")]
	pub children: Vec<tg::Id>,

	#[tangram_serialize(id = 0)]
	pub id: tg::group::Id,

	#[tangram_serialize(id = 1)]
	pub name: String,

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
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct PutNodeObjectMessage {
	#[tangram_serialize(id = 1)]
	#[serde_as(as = "BytesBase64")]
	pub bytes: Bytes,

	#[tangram_serialize(id = 0)]
	pub id: tg::object::Id,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "Option::is_none")]
	pub metadata: Option<tg::object::Metadata>,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Option::is_none")]
	pub permissions: Option<tg::authorization::permission::object::Set>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 4, skip_serializing_if = "Option::is_none")]
	pub subject: Option<tg::authorization::Subject>,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct PutNodeOrganizationMessage {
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
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct PutNodeProcessMessage {
	#[tangram_serialize(id = 1)]
	#[serde_as(as = "BytesBase64")]
	pub bytes: Bytes,

	#[tangram_serialize(id = 0)]
	pub id: tg::process::Id,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "Option::is_none")]
	pub metadata: Option<tg::process::Metadata>,
}

#[derive(
	Clone,
	Debug,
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

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Option::is_none")]
	pub parent: Option<tg::Id>,

	#[tangram_serialize(id = 4)]
	pub specifier: tg::Specifier,

	#[tangram_serialize(id = 1)]
	pub target: tg::Id,

	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(default, id = 6, skip_serializing_if = "is_false")]
	pub target_included: bool,

	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[tangram_serialize(default, id = 5, skip_serializing_if = "Vec::is_empty")]
	pub tokens: Vec<tg::authorization::Token>,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct PutNodeUserMessage {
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
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct PutMissingMessage {
	#[tangram_serialize(id = 0)]
	pub selector: tg::Selector<tg::Id>,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "Option::is_none")]
	pub subject: Option<tg::authorization::Subject>,

	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "Vec::is_empty")]
	pub tokens: Vec<tg::authorization::Token>,
}

#[derive(
	Clone,
	Debug,
	Default,
	Eq,
	PartialEq,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct ProgressMessage {
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "is_default")]
	pub skipped: ProgressMessageAmounts,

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
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct ProgressMessageAmounts {
	#[serde(default, skip_serializing_if = "num::Zero::is_zero")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "num::Zero::is_zero")]
	pub bytes: u64,

	#[serde(default, skip_serializing_if = "num::Zero::is_zero")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "num::Zero::is_zero")]
	pub groups: u64,

	#[serde(default, skip_serializing_if = "num::Zero::is_zero")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "num::Zero::is_zero")]
	pub objects: u64,

	#[serde(default, skip_serializing_if = "num::Zero::is_zero")]
	#[tangram_serialize(default, id = 4, skip_serializing_if = "num::Zero::is_zero")]
	pub organizations: u64,

	#[serde(default, skip_serializing_if = "num::Zero::is_zero")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "num::Zero::is_zero")]
	pub processes: u64,

	#[serde(default, skip_serializing_if = "num::Zero::is_zero")]
	#[tangram_serialize(default, id = 5, skip_serializing_if = "num::Zero::is_zero")]
	pub sandboxes: u64,

	#[serde(default, skip_serializing_if = "num::Zero::is_zero")]
	#[tangram_serialize(default, id = 8, skip_serializing_if = "num::Zero::is_zero")]
	pub secrets: u64,

	#[serde(default, skip_serializing_if = "num::Zero::is_zero")]
	#[tangram_serialize(default, id = 6, skip_serializing_if = "num::Zero::is_zero")]
	pub tags: u64,

	#[serde(default, skip_serializing_if = "num::Zero::is_zero")]
	#[tangram_serialize(default, id = 7, skip_serializing_if = "num::Zero::is_zero")]
	pub users: u64,
}

impl Arg {
	/// Write the arg for a remote that the sync is forwarded to, keeping only the remote's own tokens for the roots and omitting the peer, which the remote cannot name.
	#[must_use]
	pub fn for_remote(mut self, remote: &tg::location::Remote) -> Self {
		let location = tg::Location::Remote(remote.clone());
		for root in &mut self.get {
			root.tokens = root.tokens.for_location(&location);
		}
		for root in &mut self.put {
			root.tokens = root.tokens.for_location(&location);
		}
		for root in &mut self.roots {
			root.options.tokens = root.options.tokens.for_location(&location);
		}
		let local = tg::location::Local {
			region: remote.region.clone(),
		};
		self.location = Some(tg::Location::Local(local).into());
		self.peer = None;
		self
	}

	/// Get this side's tokens for a root.
	#[must_use]
	pub fn root_tokens(&self, selector: &tg::Selector<tg::Id>) -> tg::authorization::Tokens {
		let mut tokens = tg::authorization::Tokens::default();
		for root in self.roots.iter().filter(|root| root.node == *selector) {
			tokens.inherit(&root.options.tokens);
		}
		tokens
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
			tokens: tg::authorization::Tokens::default(),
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

		// Keep nested roots intact when their availability or tokens serialize as empty records.
		if !arg.get.is_empty() || !arg.put.is_empty() {
			request = request.header(tangram_http::body::arg::HEADER, "true");
		}

		// Send a sync that joins an attach or a process over the connection of its nonce or process, so that the server that resolves the join answers it over its local channel.
		let affinity = match &arg.sync {
			Some(tg::sync::Join::Attach(nonce)) => Some(crate::http::Affinity::Nonce(*nonce)),
			Some(tg::sync::Join::Process(process)) => {
				Some(crate::http::Affinity::Process(process.id.clone()))
			},
			Some(tg::sync::Join::Runner(_) | tg::sync::Join::Sync(_)) | None => None,
		};
		if let Some(affinity) = affinity {
			request = request.extension(affinity);
		}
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

impl RootNode for tg::Id {
	fn is_object(&self) -> bool {
		self.kind().is_object()
	}
}

impl RootNode for tg::Referent<tg::Selector<tg::Id>> {
	fn is_object(&self) -> bool {
		matches!(&self.node, tg::Selector::Id(id) if id.kind().is_object())
	}
}

impl<T: RootNode + std::str::FromStr> std::str::FromStr for Root<T> {
	type Err = T::Err;

	fn from_str(value: &str) -> Result<Self, Self::Err> {
		value.parse().map(Self::new)
	}
}

impl TryFrom<Message> for tangram_http::sse::Event {
	type Error = tg::Error;

	fn try_from(message: Message) -> tg::Result<Self> {
		let (event, data) = match message {
			Message::End => ("end", serde_json::to_string(&())),
			Message::Get(message) => ("get", serde_json::to_string(&message)),
			Message::Put(message) => ("put", serde_json::to_string(&message)),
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
			Some("end") => serde_json::from_str::<()>(&event.data).map(|()| Self::End),
			Some("error") => {
				let error: tg::Either<tg::error::Data, tg::error::Id> =
					serde_json::from_str(&event.data).map_err(|error| {
						tg::error!(!error, "failed to deserialize the sync error")
					})?;
				return Err(error.try_into()?);
			},
			Some("get") => serde_json::from_str(&event.data).map(Self::Get),
			Some("put") => serde_json::from_str(&event.data).map(Self::Put),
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
