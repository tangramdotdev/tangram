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
}
