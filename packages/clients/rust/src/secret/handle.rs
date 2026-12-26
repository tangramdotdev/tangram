use crate::prelude::*;

/// A reference to a secret, with an optional checksum of its value.
#[derive(
	Clone,
	Debug,
	Eq,
	PartialEq,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Secret {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub checksum: Option<tg::Checksum>,

	#[tangram_serialize(id = 1)]
	pub selector: tg::secret::Selector,
}

#[derive(serde::Deserialize)]
#[serde(remote = "Secret", deny_unknown_fields)]
pub(crate) struct SecretArg {
	#[serde(default)]
	checksum: Option<tg::Checksum>,

	selector: tg::secret::Selector,
}

crate::request::deserialize_as!(SecretArg, Secret);

impl Secret {
	#[must_use]
	pub fn new(selector: impl Into<tg::secret::Selector>, checksum: Option<tg::Checksum>) -> Self {
		let selector = selector.into();
		Self { checksum, selector }
	}

	#[must_use]
	pub fn checksum(&self) -> Option<&tg::Checksum> {
		self.checksum.as_ref()
	}

	#[must_use]
	pub fn selector(&self) -> &tg::secret::Selector {
		&self.selector
	}

	pub async fn read(&self) -> tg::Result<String> {
		let instance = tg::instance()?;
		self.read_with_instance(instance).await
	}

	pub async fn read_with_instance<I>(&self, instance: &I) -> tg::Result<String>
	where
		I: tg::Instance,
	{
		let arg = tg::secret::read::Arg {
			checksum: self.checksum.clone(),
			..Default::default()
		};
		let output = instance
			.try_read_secret(&self.selector, arg)
			.await
			.map_err(
				|error| tg::error!(!error, secret = %self.selector, "failed to read the secret"),
			)?
			.ok_or_else(|| {
				tg::error!(
					secret = %self.selector,
					"the secret does not exist or the principal may not read it"
				)
			})?;
		Ok(output.value)
	}
}

impl std::fmt::Display for Secret {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		let mut printer = tg::value::print::Printer::new(f, tg::value::print::Options::default());
		printer.secret(self)?;
		Ok(())
	}
}
