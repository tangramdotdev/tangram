use {tangram_client::prelude::*, tangram_util::serde::is_default};

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Arg {
	/// The account for which to put a storage entry for each process that exists.
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub account: Option<crate::usage::Account>,

	/// Whether to return each process's data.
	#[tangram_serialize(default, id = 1, skip_serializing_if = "is_default")]
	pub data: bool,

	#[tangram_serialize(id = 2)]
	pub ids: Vec<tg::process::Id>,

	/// The permissions to put for the account on each process, one for each ID.
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Option::is_none")]
	pub permissions: Option<Vec<tg::authorization::permission::Set>>,

	/// Whether to put the account on each process.
	#[tangram_serialize(default, id = 4, skip_serializing_if = "is_default")]
	pub put_account: bool,

	#[tangram_serialize(id = 5)]
	pub time_to_touch: std::time::Duration,

	#[tangram_serialize(id = 6)]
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
				"expected one permission set for each process to touch"
			));
		}
		Ok(())
	}
}
