use crate::prelude::*;

#[derive(Clone, Debug)]
pub enum Authority {
	Token(tg::Checksum),
	Tokens(tg::Checksum),
}

impl Authority {
	#[must_use]
	pub fn source(name: &str, url: &str) -> tg::Checksum {
		let mut writer = tg::checksum::Writer::new(tg::checksum::Algorithm::Blake3);
		writer.update(name.as_bytes());
		writer.update([0]);
		writer.update(url.as_bytes());
		writer.finalize()
	}

	pub fn token(token: &tg::authorization::Token) -> tg::Result<Self> {
		let mut writer = tg::checksum::Writer::new(tg::checksum::Algorithm::Blake3);
		writer.update(token.to_bytes()?);
		Ok(Self::Token(writer.finalize()))
	}

	/// Identify the complete set of proofs and the remote account that supplied the response.
	pub fn tokens(context: &tg::Context, tokens: &[tg::authorization::Token]) -> tg::Result<Self> {
		let tokens = tokens.iter().collect::<std::collections::BTreeSet<_>>();
		let bytes = serde_json::to_vec(&(
			context.process(),
			context.sandbox(),
			context.token(),
			tokens,
		))
		.map_err(|error| tg::error!(!error, "failed to encode the remote authority"))?;
		let mut writer = tg::checksum::Writer::new(tg::checksum::Algorithm::Blake3);
		writer.update(bytes);
		Ok(Self::Tokens(writer.finalize()))
	}

	#[must_use]
	pub fn parts(&self) -> (i32, String) {
		match self {
			Self::Token(checksum) => (0, checksum.to_string()),
			Self::Tokens(checksum) => (1, checksum.to_string()),
		}
	}
}
