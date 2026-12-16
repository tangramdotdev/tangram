use {foundationdb_tuple as tuple, std::collections::BTreeMap, tangram_client::prelude::*};

// Reserve the two key kinds after the log cache in the local cache backends.
const TOKENS: i32 = 10;
const EXPIRATION: i32 = 11;

#[derive(Clone, Debug)]
pub struct Key {
	pub expires_at: i64,
	pub key: Vec<u8>,
}

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Value {
	#[tangram_serialize(id = 0)]
	pub children: BTreeMap<tg::object::Id, Vec<tg::authorization::Token>>,
}

impl Key {
	pub fn new(
		id: &tg::object::Id,
		name: &str,
		url: &str,
		token: &tg::authorization::Token,
	) -> tg::Result<Self> {
		let source = tg::authorization::Authority::source(name, url).to_string();
		let (kind, authority) = tg::authorization::Authority::token(token)?.parts();
		let key = tuple::pack(&(TOKENS, id.to_bytes().as_ref(), source, kind, authority));
		Ok(Self {
			expires_at: token.body.expires_at,
			key,
		})
	}

	#[must_use]
	pub fn expiration(&self) -> Vec<u8> {
		tuple::pack(&(EXPIRATION, self.expires_at, self.key.as_slice()))
	}

	#[must_use]
	pub fn expiration_prefix() -> Vec<u8> {
		tuple::pack(&(EXPIRATION,))
	}

	pub fn expired(key: &[u8], now: i64) -> tg::Result<Option<Vec<u8>>> {
		let (_, expiration, key): (i32, i64, tuple::Bytes<'_>) = tuple::unpack(key)
			.map_err(|error| tg::error!(!error, "failed to unpack the object token expiration"))?;
		Ok((expiration < now).then(|| key.to_vec()))
	}
}

impl Value {
	pub fn serialize(&self) -> tg::Result<Vec<u8>> {
		tangram_serialize::to_vec(self)
			.map_err(|error| tg::error!(!error, "failed to serialize the object tokens"))
	}

	pub fn deserialize(bytes: &[u8]) -> tg::Result<Self> {
		tangram_serialize::from_slice(bytes)
			.map_err(|error| tg::error!(!error, "failed to deserialize the object tokens"))
	}
}
