use {
	aes_gcm::{
		Aes256Gcm, KeyInit as _, Nonce,
		aead::{Aead as _, Payload},
	},
	std::collections::BTreeMap,
	tangram_client::prelude::*,
};

const HEADER_LENGTH: usize = 2;
const KEY_LENGTH: usize = 32;
const NONCE_LENGTH: usize = 12;
const VERSION: u8 = 0;

/// The keys that encrypt secret values at rest, of which the first encrypts new values and every key decrypts.
#[derive(Clone, Default)]
pub struct Cipher {
	keys: BTreeMap<String, Key>,
	primary: Option<String>,
}

/// A value as it is stored, which is the plaintext when no key encrypted it.
pub struct Sealed {
	pub key: Option<String>,
	pub value: String,
}

#[derive(Clone)]
enum Key {
	Aes256Gcm(Aes256Gcm),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
enum Algorithm {
	Aes256Gcm = 0,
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
			let cipher = match key.algorithm {
				tangram_server_core::config::SecretAlgorithm::Aes256Gcm => {
					let cipher = Aes256Gcm::new_from_slice(&bytes).map_err(
						|_| tg::error!(id = %key.id, "the secret key has an invalid length"),
					)?;
					Key::Aes256Gcm(cipher)
				},
			};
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
			.map(|(id, bytes)| {
				(
					(*id).to_owned(),
					Key::Aes256Gcm(Aes256Gcm::new_from_slice(bytes).unwrap()),
				)
			})
			.collect();
		Self { keys, primary }
	}

	/// Seal a value with the primary key, binding the envelope header and secret ID into the AEAD associated data, or keep it as given when there is no key.
	pub fn seal(&self, id: &tg::secret::Id, value: &str) -> tg::Result<Sealed> {
		let Some(primary) = &self.primary else {
			let sealed = Sealed {
				key: None,
				value: value.to_owned(),
			};
			return Ok(sealed);
		};
		let key = self.keys.get(primary).unwrap();
		let header = [VERSION, u8::from(key.algorithm())];
		let aad = associated_data(header, id);
		let (nonce, ciphertext) = match key {
			Key::Aes256Gcm(cipher) => {
				let nonce = rand::random::<[u8; NONCE_LENGTH]>();
				let payload = Payload {
					aad: &aad,
					msg: value.as_bytes(),
				};
				let ciphertext = cipher
					.encrypt(&Nonce::from(nonce), payload)
					.map_err(|_| tg::error!("failed to encrypt the secret value"))?;
				(nonce, ciphertext)
			},
		};
		let mut bytes = Vec::with_capacity(HEADER_LENGTH + NONCE_LENGTH + ciphertext.len());
		bytes.extend_from_slice(&header);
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
		let Some(key_id) = sealed.key else {
			return Ok(sealed.value);
		};
		let key = self.keys.get(&key_id).ok_or_else(
			|| tg::error!(key = %key_id, "the secret value is encrypted with a key that is not configured"),
		)?;
		let bytes = data_encoding::BASE64
			.decode(sealed.value.as_bytes())
			.map_err(|_| tg::error!("the stored secret value is invalid"))?;
		let [version, algorithm, body @ ..] = bytes.as_slice() else {
			return Err(tg::error!("the stored secret value is invalid"));
		};
		if *version != VERSION {
			return Err(tg::error!(%version, "unsupported secret encryption version"));
		}
		let algorithm = Algorithm::try_from(*algorithm)?;
		if algorithm != key.algorithm() {
			return Err(tg::error!(
				key = %key_id,
				"the stored secret algorithm does not match the configured key",
			));
		}
		let header = [*version, u8::from(algorithm)];
		let aad = associated_data(header, id);
		let plaintext = match key {
			Key::Aes256Gcm(cipher) => {
				if body.len() < NONCE_LENGTH {
					return Err(tg::error!("the stored secret value is invalid"));
				}
				let (nonce, ciphertext) = body.split_at(NONCE_LENGTH);
				let nonce = Nonce::try_from(nonce)
					.map_err(|_| tg::error!("the stored secret value is invalid"))?;
				let payload = Payload {
					aad: &aad,
					msg: ciphertext,
				};
				cipher
					.decrypt(&nonce, payload)
					.map_err(|_| tg::error!(key = %key_id, "failed to decrypt the secret value"))?
			},
		};
		let value = String::from_utf8(plaintext)
			.map_err(|_| tg::error!("the decrypted secret value is not valid UTF-8"))?;

		Ok(value)
	}
}

impl Key {
	fn algorithm(&self) -> Algorithm {
		match self {
			Self::Aes256Gcm(_) => Algorithm::Aes256Gcm,
		}
	}
}

impl From<Algorithm> for u8 {
	fn from(value: Algorithm) -> Self {
		value as u8
	}
}

impl TryFrom<u8> for Algorithm {
	type Error = tg::Error;

	fn try_from(value: u8) -> tg::Result<Self> {
		match value {
			0 => Ok(Self::Aes256Gcm),
			_ => Err(tg::error!(%value, "unsupported secret encryption algorithm")),
		}
	}
}

/// Build the AEAD associated data from the two-byte envelope header `[version, algorithm]` followed by the secret's ID.
fn associated_data(header: [u8; HEADER_LENGTH], id: &tg::secret::Id) -> Vec<u8> {
	let id = id.to_string();
	let mut aad = Vec::with_capacity(header.len() + id.len());
	aad.extend_from_slice(&header);
	aad.extend_from_slice(id.as_bytes());
	aad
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
		super::{
			Algorithm, Cipher, HEADER_LENGTH, NONCE_LENGTH, Sealed, VERSION, associated_data,
			parse_key,
		},
		aes_gcm::{
			Aes256Gcm, KeyInit as _, Nonce,
			aead::{Aead as _, Payload},
		},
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
		let decoded = data_encoding::BASE64
			.decode(sealed.value.as_bytes())
			.unwrap();
		assert_eq!(decoded[0], VERSION);
		assert_eq!(decoded[1], u8::from(Algorithm::Aes256Gcm));
		assert_eq!(cipher.open(&id, sealed).unwrap(), "value");
	}

	#[test]
	fn envelope_header_is_validated_and_bound_in_aad() {
		let key_bytes = [1; 32];
		let cipher = Cipher::with_keys(&[("a", key_bytes)]);
		let id = tg::secret::Id::new();
		let sealed = cipher.seal(&id, "value").unwrap();
		let decoded = data_encoding::BASE64
			.decode(sealed.value.as_bytes())
			.unwrap();

		// Tampering with the version byte fails with a clean version error.
		let mut bad_version = decoded.clone();
		bad_version[0] = VERSION + 1;
		let tampered = Sealed {
			key: sealed.key.clone(),
			value: data_encoding::BASE64.encode(&bad_version),
		};
		let error = cipher.open(&id, tampered).unwrap_err();
		assert_eq!(error.to_string(), "unsupported secret encryption version");

		// Tampering with the algorithm byte fails with a clean algorithm error.
		let mut bad_algorithm = decoded.clone();
		bad_algorithm[1] = 1;
		let tampered = Sealed {
			key: sealed.key.clone(),
			value: data_encoding::BASE64.encode(&bad_algorithm),
		};
		let error = cipher.open(&id, tampered).unwrap_err();
		assert_eq!(error.to_string(), "unsupported secret encryption algorithm");

		// The AEAD tag itself covers the header bytes alongside the secret ID.
		let raw_cipher = Aes256Gcm::new_from_slice(&key_bytes).unwrap();
		let (nonce, ciphertext) = decoded[HEADER_LENGTH..].split_at(NONCE_LENGTH);
		let nonce = Nonce::try_from(nonce).unwrap();
		let id_only_aad = id.to_string();
		let payload = Payload {
			aad: id_only_aad.as_bytes(),
			msg: ciphertext,
		};
		assert!(raw_cipher.decrypt(&nonce, payload).is_err());
		let wrong_version_aad = associated_data([VERSION + 1, u8::from(Algorithm::Aes256Gcm)], &id);
		let payload = Payload {
			aad: &wrong_version_aad,
			msg: ciphertext,
		};
		assert!(raw_cipher.decrypt(&nonce, payload).is_err());
		let wrong_algorithm_aad = associated_data([VERSION, 1], &id);
		let payload = Payload {
			aad: &wrong_algorithm_aad,
			msg: ciphertext,
		};
		assert!(raw_cipher.decrypt(&nonce, payload).is_err());
		let expected_aad = associated_data([VERSION, u8::from(Algorithm::Aes256Gcm)], &id);
		let payload = Payload {
			aad: &expected_aad,
			msg: ciphertext,
		};
		let plaintext = raw_cipher.decrypt(&nonce, payload).unwrap();
		assert_eq!(plaintext, b"value");
	}

	#[test]
	fn truncated_envelopes_fail_to_open() {
		let cipher = Cipher::with_keys(&[("a", [1; 32])]);
		let id = tg::secret::Id::new();
		for bytes in [
			vec![],
			vec![VERSION],
			vec![VERSION, u8::from(Algorithm::Aes256Gcm)],
			vec![VERSION, u8::from(Algorithm::Aes256Gcm), 0, 1, 2],
		] {
			let sealed = Sealed {
				key: Some("a".to_owned()),
				value: data_encoding::BASE64.encode(&bytes),
			};
			let error = cipher.open(&id, sealed).unwrap_err();
			assert_eq!(error.to_string(), "the stored secret value is invalid");
		}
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
