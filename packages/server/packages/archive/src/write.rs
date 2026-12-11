use tangram_client::prelude::*;

/// A call's archive writes.
#[derive(Clone, Debug, Default, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Arg {
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Vec::is_empty")]
	pub writes: Vec<crate::Write>,
}

/// A write of an object to the archive.
#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Write {
	#[tangram_serialize(id = 0)]
	pub object: tg::object::Id,

	#[tangram_serialize(id = 1)]
	pub put: [u8; 16],
}

impl Arg {
	pub fn deserialize(bytes: &[u8]) -> tg::Result<Self> {
		tangram_serialize::from_slice(bytes)
			.map_err(|error| tg::error!(!error, "failed to deserialize the archive write arg"))
	}

	pub fn serialize(&self) -> tg::Result<Vec<u8>> {
		tangram_serialize::to_vec(self)
			.map_err(|error| tg::error!(!error, "failed to serialize the archive write arg"))
	}

	#[must_use]
	pub fn is_empty(&self) -> bool {
		self.writes.is_empty()
	}
}
