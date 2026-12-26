use {crate::prelude::*, tangram_uri::Uri};

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
pub struct Data {
	pub id: tg::remote::Id,

	pub name: String,

	#[deser(default, skip_serializing_if = tg::Principal::is_root)]
	#[serde(default, skip_serializing_if = "tg::Principal::is_root")]
	pub principal: tg::Principal,

	#[deser(default)]
	#[serde(default)]
	pub trusted: bool,

	pub url: Uri,
}
