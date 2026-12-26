use crate::prelude::*;

#[derive(
	Clone,
	Copy,
	Debug,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	derive_more::Display,
	deser::Deserialize,
	deser::Serialize,
	serde_with::DeserializeFromStr,
	serde_with::SerializeDisplay,
)]
#[deser(as = deser::adapters::DisplayFromStr)]
pub enum Algorithm {
	#[display("blake3")]
	Blake3,

	#[display("hmac_sha256")]
	HmacSha256,
}

#[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Secret {
	pub algorithm: Algorithm,
	pub bytes: [u8; 32],
	pub id: u64,
}

impl Secret {
	#[must_use]
	pub fn new(id: u64, algorithm: Algorithm, bytes: [u8; 32]) -> Self {
		Self {
			algorithm,
			bytes,
			id,
		}
	}

	#[must_use]
	pub fn generate(id: u64, algorithm: Algorithm) -> Self {
		Self::new(id, algorithm, rand::random())
	}

	pub fn from_slice(id: u64, algorithm: Algorithm, bytes: &[u8]) -> tg::Result<Self> {
		let bytes = bytes.try_into().map_err(|_| tg::error!("invalid secret"))?;
		Ok(Self::new(id, algorithm, bytes))
	}

	/// Compute the MAC of the input, truncated to 16 bytes.
	#[must_use]
	pub fn sign(&self, input: &[u8]) -> Vec<u8> {
		match self.algorithm {
			Algorithm::Blake3 => blake3::keyed_hash(&self.bytes, input).as_bytes()[..16].to_vec(),
			Algorithm::HmacSha256 => {
				let key = aws_lc_rs::hmac::Key::new(aws_lc_rs::hmac::HMAC_SHA256, &self.bytes);
				aws_lc_rs::hmac::sign(&key, input).as_ref()[..16].to_vec()
			},
		}
	}

	/// Verify the signature in constant time.
	pub fn verify(&self, input: &[u8], signature: &[u8]) -> tg::Result<()> {
		let expected = self.sign(input);
		aws_lc_rs::constant_time::verify_slices_are_equal(&expected, signature)
			.map_err(|_| tg::error!("invalid signature"))?;
		Ok(())
	}
}

impl std::str::FromStr for Algorithm {
	type Err = tg::Error;

	fn from_str(value: &str) -> tg::Result<Self, Self::Err> {
		match value {
			"blake3" => Ok(Self::Blake3),
			"hmac_sha256" => Ok(Self::HmacSha256),
			_ => Err(tg::error!("invalid algorithm")),
		}
	}
}

impl std::fmt::Debug for Secret {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		// Omit the bytes so that the secret is not written to logs.
		f.debug_struct("Secret")
			.field("algorithm", &self.algorithm)
			.field("id", &self.id)
			.finish_non_exhaustive()
	}
}

#[cfg(test)]
mod tests {
	use crate as tg;

	#[test]
	fn algorithm_round_trips() {
		for algorithm in [
			tg::authentication::Algorithm::Blake3,
			tg::authentication::Algorithm::HmacSha256,
		] {
			let string = algorithm.to_string();
			assert_eq!(
				string.parse::<tg::authentication::Algorithm>().unwrap(),
				algorithm
			);
		}
	}

	#[test]
	fn secret_debug_omits_the_bytes() {
		let secret =
			tg::authentication::Secret::new(0, tg::authentication::Algorithm::Blake3, [0xab; 32]);
		let output = format!("{secret:?}");
		assert_eq!(output, "Secret { algorithm: Blake3, id: 0, .. }");
	}
}
