use {std::collections::BTreeMap, tangram_client::prelude::*};

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Key {
	#[tangram_serialize(id = 0)]
	pub authority: String,
	#[tangram_serialize(id = 1)]
	pub id: tg::process::Id,
	#[tangram_serialize(id = 2)]
	pub kind: i32,
	#[tangram_serialize(id = 3)]
	pub source: String,
}

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Put {
	#[tangram_serialize(id = 0)]
	pub expires_at: i64,
	#[tangram_serialize(id = 1)]
	pub key: Key,
	#[tangram_serialize(id = 2)]
	pub value: Vec<u8>,
}

#[derive(Clone, Debug, Default, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Value {
	#[tangram_serialize(id = 0)]
	pub children: BTreeMap<
		tg::authorization::permission::process::Permission,
		BTreeMap<tg::Id, Vec<tg::authorization::Token>>,
	>,
}

impl Key {
	pub fn new(
		id: &tg::process::Id,
		name: &str,
		url: &str,
		token: &tg::authorization::Token,
	) -> tg::Result<Self> {
		let (kind, authority) = tg::authorization::Authority::token(token)?.parts();
		let source = tg::authorization::Authority::source(name, url).to_string();
		Ok(Self {
			authority,
			id: id.clone(),
			kind,
			source,
		})
	}
}

impl Value {
	pub fn serialize(&self) -> tg::Result<Vec<u8>> {
		tangram_serialize::to_vec(self)
			.map_err(|error| tg::error!(!error, "failed to serialize the process tokens"))
	}

	pub fn deserialize(bytes: &[u8]) -> tg::Result<Self> {
		tangram_serialize::from_slice(bytes)
			.map_err(|error| tg::error!(!error, "failed to deserialize the process tokens"))
	}
}
