use {
	crate::prelude::*,
	tangram_util::varint::{ReadExt as _, WriteExt as _},
};

const VERSION: u8 = 0;
const SIGNED: u8 = 0;
const SECRET: u8 = 1;

#[derive(Clone)]
pub enum String {
	Secret(tg::token::Secret),
	Signed {
		expires_at: i64,
		principal: tg::Principal,
		secret: u64,
		signature: Vec<u8>,
	},
}

impl String {
	#[must_use]
	pub fn generate() -> Self {
		Self::Secret(tg::token::Secret::generate())
	}

	pub fn sign(
		principal: tg::Principal,
		expires_at: i64,
		secret: &tg::authentication::Secret,
	) -> tg::Result<Self> {
		let input = Self::signed_bytes(&principal, expires_at)?;
		let signature = secret.sign(&input);
		let token = Self::Signed {
			expires_at,
			principal,
			secret: secret.id,
			signature,
		};
		Ok(token)
	}

	fn signed_bytes(principal: &tg::Principal, expires_at: i64) -> tg::Result<Vec<u8>> {
		let id: tg::Id = match principal {
			tg::Principal::Process(id) => id.clone().into(),
			tg::Principal::Sandbox(id) => id.clone().into(),
			_ => return Err(tg::error!("invalid signed token principal")),
		};
		let mut bytes = vec![VERSION, SIGNED];
		id.to_writer(&mut bytes)?;
		let expires_at = u64::try_from(expires_at).map_err(|_| tg::error!("invalid expiration"))?;
		bytes.write_uvarint(expires_at).unwrap();
		Ok(bytes)
	}

	pub fn verify_at(&self, key: &tg::authentication::Secret, now: i64) -> tg::Result<()> {
		let Self::Signed {
			expires_at,
			principal,
			secret,
			signature,
		} = self
		else {
			return Err(tg::error!("expected a signed token"));
		};
		if *secret != key.id {
			return Err(tg::error!("invalid secret"));
		}
		let input = Self::signed_bytes(principal, *expires_at)?;
		key.verify(&input, signature)?;
		if now >= *expires_at {
			return Err(tg::error!("expired token"));
		}
		Ok(())
	}

	pub fn to_bytes(&self) -> tg::Result<Vec<u8>> {
		match self {
			Self::Secret(secret) => {
				let mut bytes = vec![VERSION, SECRET];
				bytes.extend_from_slice(secret.as_bytes());
				Ok(bytes)
			},
			Self::Signed {
				expires_at,
				principal,
				secret,
				signature,
			} => {
				let mut bytes = Self::signed_bytes(principal, *expires_at)?;
				bytes.write_uvarint(*secret).unwrap();
				bytes.extend_from_slice(signature);
				Ok(bytes)
			},
		}
	}

	pub fn from_slice(bytes: &[u8]) -> tg::Result<Self> {
		let [version, kind, body @ ..] = bytes else {
			return Err(tg::error!("invalid token string"));
		};
		if *version != VERSION {
			return Err(tg::error!("unsupported token string version"));
		}
		match *kind {
			SECRET => Ok(Self::Secret(tg::token::Secret::from_slice(body)?)),
			SIGNED => {
				let mut reader = body;
				let id = tg::Id::from_reader(&mut reader)?;
				let principal = match id.kind() {
					tg::id::Kind::Process => tg::Principal::Process(id.try_into()?),
					tg::id::Kind::Sandbox => tg::Principal::Sandbox(id.try_into()?),
					_ => return Err(tg::error!("invalid signed token principal")),
				};
				let expires_at = reader
					.read_uvarint()
					.map_err(|error| tg::error!(!error, "failed to read the expiration"))?;
				let expires_at =
					i64::try_from(expires_at).map_err(|_| tg::error!("invalid expiration"))?;
				let secret = reader
					.read_uvarint()
					.map_err(|error| tg::error!(!error, "failed to read the secret ID"))?;
				if reader.is_empty() {
					return Err(tg::error!("missing the signature"));
				}
				let signature = reader.to_vec();
				let token = Self::Signed {
					expires_at,
					principal,
					secret,
					signature,
				};
				Ok(token)
			},
			_ => Err(tg::error!("invalid token string kind")),
		}
	}
}

impl std::fmt::Display for String {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		let bytes = self.to_bytes().map_err(|_| std::fmt::Error)?;
		write!(f, "{}", tg::id::ENCODING.encode(&bytes))
	}
}

impl std::str::FromStr for String {
	type Err = tg::Error;

	fn from_str(value: &str) -> tg::Result<Self> {
		let bytes = tg::id::ENCODING
			.decode(value.as_bytes())
			.map_err(|error| tg::error!(!error, "invalid token string"))?;
		let token = Self::from_slice(&bytes)?;

		Ok(token)
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn signed_token_round_trips_and_verifies() {
		let secret = tg::authentication::Secret::generate(3, tg::authentication::Algorithm::Blake3);
		for principal in [
			tg::Principal::Process(tg::process::Id::new()),
			tg::Principal::Sandbox(tg::sandbox::Id::new()),
		] {
			let token = String::sign(principal.clone(), 20, &secret).unwrap();
			let parsed = token.to_string().parse::<String>().unwrap();
			let mut bytes = vec![0, 0];
			principal.to_id().unwrap().to_writer(&mut bytes).unwrap();
			bytes.extend([20, 3]);
			assert!(parsed.to_bytes().unwrap().starts_with(&bytes));
			parsed.verify_at(&secret, 19).unwrap();
			assert_eq!(
				parsed.verify_at(&secret, 20).unwrap_err().to_string(),
				"expired token"
			);
			assert_eq!(
				parsed.verify_at(&secret, 21).unwrap_err().to_string(),
				"expired token"
			);
			let other =
				tg::authentication::Secret::generate(3, tg::authentication::Algorithm::Blake3);
			assert!(parsed.verify_at(&other, 15).is_err());
		}
		assert!(String::sign(tg::Principal::Root, 20, &secret).is_err());
	}

	#[test]
	fn secret_token_round_trips() {
		let token = String::generate();
		let bytes = token.to_bytes().unwrap();
		assert_eq!(&bytes[..2], &[0, 1]);
		assert_eq!(bytes.len(), 34);
		let parsed = token.to_string().parse::<String>().unwrap();
		assert_eq!(parsed.to_bytes().unwrap(), bytes);
		assert!(String::from_slice(&bytes[..33]).is_err());
		assert!(String::from_slice(&[0, 2]).is_err());
		assert!(String::from_slice(&[1, 1]).is_err());
		assert!(String::from_slice(&[]).is_err());
	}
}
