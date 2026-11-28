use tangram_client::prelude::*;

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Arg {
	/// The ancestor groups to put before the secret, so that the index finds the secret's ancestors when it puts their visibility entries.
	#[tangram_serialize(default, id = 4, skip_serializing_if = "Vec::is_empty")]
	pub groups: Vec<crate::group::put::Arg>,

	#[tangram_serialize(id = 0)]
	pub id: tg::secret::Id,

	#[tangram_serialize(id = 1)]
	pub parent: Option<tg::Id>,

	/// The permissions to put after the ancestor groups and the secret, so that the index finds the secret and its ancestors when it puts their visibility entries.
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Vec::is_empty")]
	pub permissions: Vec<crate::permission::put::Arg>,

	#[tangram_serialize(id = 2)]
	pub specifier: tg::Specifier,
}
