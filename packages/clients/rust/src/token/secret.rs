use crate::prelude::*;

#[derive(Clone)]
pub struct Secret([u8; 32]);

impl Secret {
	#[must_use]
	pub fn generate() -> Self {
		Self(rand::random())
	}

	pub fn from_slice(bytes: &[u8]) -> tg::Result<Self> {
		let bytes = bytes
			.try_into()
			.map_err(|_| tg::error!("invalid token secret"))?;
		Ok(Self(bytes))
	}

	#[must_use]
	pub fn as_bytes(&self) -> &[u8; 32] {
		&self.0
	}

	/// Hash only the secret bytes so the token string encoding can change independently.
	#[must_use]
	pub fn hash(&self) -> tg::Checksum {
		let mut writer = tg::checksum::Writer::new(tg::checksum::Algorithm::Blake3);
		writer.update(self.as_bytes());
		writer.finalize()
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn hash_uses_only_the_secret_bytes() {
		let bytes = [7; 32];
		let secret = Secret::from_slice(&bytes).unwrap();
		let expected = format!("blake3:{}", blake3::hash(&bytes).to_hex());
		assert_eq!(secret.hash().to_string(), expected);
	}
}
