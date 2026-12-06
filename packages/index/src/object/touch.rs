use tangram_client::prelude::*;

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Arg {
	/// The account for which to put a storage entry for each object that exists.
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub account: Option<crate::usage::Account>,

	#[tangram_serialize(id = 1)]
	pub ids: Vec<tg::object::Id>,

	/// The permissions to put for the account on each object, one for each ID.
	#[tangram_serialize(default, id = 2, skip_serializing_if = "Option::is_none")]
	pub permissions: Option<Vec<tg::authorization::permission::Set>>,

	#[tangram_serialize(id = 3)]
	pub time_to_touch: std::time::Duration,

	#[tangram_serialize(id = 4)]
	pub touched_at: i64,
}

impl Arg {
	pub fn validate(&self) -> tg::Result<()> {
		if self
			.permissions
			.as_ref()
			.is_some_and(|permissions| permissions.len() != self.ids.len())
		{
			return Err(tg::error!(
				"expected one permission set for each object to touch"
			));
		}
		Ok(())
	}
}
