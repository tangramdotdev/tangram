use {futures::FutureExt as _, tangram_client::prelude::*};

pub mod delete;
pub mod put;

/// A secret node in the index, which records where the node is and never its value.
#[derive(
	Clone, Debug, Eq, PartialEq, tangram_serialize::Deserialize, tangram_serialize::Serialize,
)]
pub struct Secret {
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub parent: Option<tg::Id>,

	#[tangram_serialize(id = 1)]
	pub specifier: tg::Specifier,
}

pub trait Index {
	fn try_get_secrets(
		&self,
		ids: &[tg::secret::Id],
	) -> impl Future<Output = tg::Result<Vec<Option<crate::secret::Secret>>>> + Send;

	fn try_get_secret(
		&self,
		id: &tg::secret::Id,
	) -> impl Future<Output = tg::Result<Option<crate::secret::Secret>>> + Send {
		self.try_get_secrets(std::slice::from_ref(id))
			.map(|result| result.map(|mut output| output.pop().unwrap()))
	}

	fn put_secrets(
		&self,
		args: &[crate::secret::put::Arg],
	) -> impl Future<Output = tg::Result<()>> + Send;

	fn delete_secrets(&self, ids: &[tg::secret::Id])
	-> impl Future<Output = tg::Result<()>> + Send;
}

impl Secret {
	pub fn serialize(&self) -> tg::Result<Vec<u8>> {
		tangram_serialize::to_vec(self)
			.map_err(|error| tg::error!(!error, "failed to serialize the secret"))
	}

	pub fn deserialize(bytes: &[u8]) -> tg::Result<Self> {
		tangram_serialize::from_slice(bytes)
			.map_err(|error| tg::error!(!error, "failed to deserialize the secret"))
	}
}
