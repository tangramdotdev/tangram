use {
	aes_gcm::{
		Aes256Gcm, KeyInit as _, Nonce,
		aead::{Aead as _, Payload},
	},
	std::collections::BTreeMap,
	tangram_client::prelude::*,
};

const KEY_LENGTH: usize = 32;
const NONCE_LENGTH: usize = 12;

/// The keys that encrypt secret values at rest, of which the first encrypts new values and every key decrypts.
#[derive(Clone, Default)]
pub struct Cipher {
	keys: BTreeMap<String, Aes256Gcm>,
	primary: Option<String>,
}

/// A value as it is stored, which is the plaintext when no key encrypted it.
pub struct Sealed {
	pub key: Option<String>,
	pub value: String,
}

impl Cipher {
	pub fn new(config: &tangram_server_core::config::Secrets) -> tg::Result<Self> {
		let mut keys = BTreeMap::new();
		for key in &config.keys {
			let bytes = std::fs::read(&key.path).map_err(
				|error| tg::error!(!error, path = %key.path.display(), "failed to read the secret key"),
			)?;
			let bytes = parse_key(&bytes).map_err(
				|error| tg::error!(!error, id = %key.id, "failed to parse the secret key"),
			)?;
			let cipher = Aes256Gcm::new_from_slice(&bytes)
				.map_err(|_| tg::error!(id = %key.id, "the secret key has an invalid length"))?;
			if keys.insert(key.id.clone(), cipher).is_some() {
				return Err(tg::error!(id = %key.id, "the secret key ID is used more than once"));
			}
		}
		let primary = config.keys.first().map(|key| key.id.clone());
		let cipher = Self { keys, primary };
		Ok(cipher)
	}

	#[cfg(test)]
	fn with_keys(keys: &[(&str, [u8; KEY_LENGTH])]) -> Self {
		let primary = keys.first().map(|(id, _)| (*id).to_owned());
		let keys = keys
			.iter()
			.map(|(id, bytes)| ((*id).to_owned(), Aes256Gcm::new_from_slice(bytes).unwrap()))
			.collect();
		Self { keys, primary }
	}

	/// Seal a value with the primary key, binding it to the secret's ID, or keep it as given when there is no key.
	pub fn seal(&self, id: &tg::secret::Id, value: &str) -> tg::Result<Sealed> {
		let Some(primary) = &self.primary else {
			let sealed = Sealed {
				key: None,
				value: value.to_owned(),
			};
			return Ok(sealed);
		};
		let cipher = self.keys.get(primary).unwrap();
		let nonce = rand::random::<[u8; NONCE_LENGTH]>();
		let aad = id.to_string();
		let payload = Payload {
			aad: aad.as_bytes(),
			msg: value.as_bytes(),
		};
		let ciphertext = cipher
			.encrypt(&Nonce::from(nonce), payload)
			.map_err(|_| tg::error!("failed to encrypt the secret value"))?;
		let mut bytes = Vec::with_capacity(NONCE_LENGTH + ciphertext.len());
		bytes.extend_from_slice(&nonce);
		bytes.extend_from_slice(&ciphertext);
		let sealed = Sealed {
			key: Some(primary.clone()),
			value: data_encoding::BASE64.encode(&bytes),
		};
		Ok(sealed)
	}

	/// Open a stored value with the key that sealed it.
	pub fn open(&self, id: &tg::secret::Id, sealed: Sealed) -> tg::Result<String> {
		let Some(key) = sealed.key else {
			return Ok(sealed.value);
		};
		let cipher = self.keys.get(&key).ok_or_else(
			|| tg::error!(%key, "the secret value is encrypted with a key that is not configured"),
		)?;
		let bytes = data_encoding::BASE64
			.decode(sealed.value.as_bytes())
			.map_err(|_| tg::error!("the stored secret value is invalid"))?;
		if bytes.len() < NONCE_LENGTH {
			return Err(tg::error!("the stored secret value is invalid"));
		}
		let (nonce, ciphertext) = bytes.split_at(NONCE_LENGTH);
		let nonce =
			Nonce::try_from(nonce).map_err(|_| tg::error!("the stored secret value is invalid"))?;
		let aad = id.to_string();
		let payload = Payload {
			aad: aad.as_bytes(),
			msg: ciphertext,
		};
		let plaintext = cipher
			.decrypt(&nonce, payload)
			.map_err(|_| tg::error!(%key, "failed to decrypt the secret value"))?;
		let value = String::from_utf8(plaintext)
			.map_err(|_| tg::error!("the decrypted secret value is not valid UTF-8"))?;
		Ok(value)
	}
}

fn parse_key(bytes: &[u8]) -> tg::Result<Vec<u8>> {
	if bytes.len() == KEY_LENGTH {
		return Ok(bytes.to_vec());
	}
	let text = std::str::from_utf8(bytes)
		.map_err(|_| tg::error!("expected 32 raw bytes or 64 hex characters"))?
		.trim();
	let bytes = data_encoding::HEXLOWER_PERMISSIVE
		.decode(text.as_bytes())
		.map_err(|_| tg::error!("expected 32 raw bytes or 64 hex characters"))?;
	if bytes.len() != KEY_LENGTH {
		return Err(tg::error!("expected 32 raw bytes or 64 hex characters"));
	}
	Ok(bytes)
}

#[cfg(test)]
mod tests {
	use {
		super::{Cipher, parse_key},
		tangram_client::prelude::*,
	};

	#[test]
	fn values_are_stored_as_given_without_keys() {
		let cipher = Cipher::default();
		let id = tg::secret::Id::new();
		let sealed = cipher.seal(&id, "value").unwrap();
		assert!(sealed.key.is_none());
		assert_eq!(sealed.value, "value");
		assert_eq!(cipher.open(&id, sealed).unwrap(), "value");
	}

	#[test]
	fn values_round_trip_and_are_not_stored_in_plaintext() {
		let cipher = Cipher::with_keys(&[("a", [1; 32])]);
		let id = tg::secret::Id::new();
		let sealed = cipher.seal(&id, "value").unwrap();
		assert_eq!(sealed.key.as_deref(), Some("a"));
		assert!(!sealed.value.contains("value"));
		assert_eq!(cipher.open(&id, sealed).unwrap(), "value");
	}

	#[test]
	fn rotated_keys_open_old_values() {
		let old = Cipher::with_keys(&[("a", [1; 32])]);
		let new = Cipher::with_keys(&[("b", [2; 32]), ("a", [1; 32])]);
		let id = tg::secret::Id::new();
		let sealed = old.seal(&id, "value").unwrap();
		assert_eq!(new.open(&id, sealed).unwrap(), "value");
		let sealed = new.seal(&id, "value").unwrap();
		assert_eq!(sealed.key.as_deref(), Some("b"));
	}

	#[test]
	fn values_are_bound_to_their_secret() {
		let cipher = Cipher::with_keys(&[("a", [1; 32])]);
		let id = tg::secret::Id::new();
		let other = tg::secret::Id::new();
		let sealed = cipher.seal(&id, "value").unwrap();
		assert!(cipher.open(&other, sealed).is_err());
	}

	#[test]
	fn missing_keys_fail_to_open() {
		let old = Cipher::with_keys(&[("a", [1; 32])]);
		let new = Cipher::with_keys(&[("b", [2; 32])]);
		let id = tg::secret::Id::new();
		let sealed = old.seal(&id, "value").unwrap();
		assert!(new.open(&id, sealed).is_err());
	}

	#[test]
	fn keys_parse_from_raw_and_hex() {
		assert_eq!(parse_key(&[7; 32]).unwrap(), vec![7; 32]);
		let hex = format!("{}\n", "07".repeat(32));
		assert_eq!(parse_key(hex.as_bytes()).unwrap(), vec![7; 32]);
		assert!(parse_key(b"short").is_err());
	}
}
