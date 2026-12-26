use {crate::prelude::*, tangram_uri::Uri};

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct Data {
	pub id: tg::remote::Id,

	pub name: String,

	#[deser(default, skip_serializing_if = tg::Principal::is_root)]
	pub principal: tg::Principal,

	#[deser(default)]
	pub trusted: bool,

	pub url: Uri,
}
