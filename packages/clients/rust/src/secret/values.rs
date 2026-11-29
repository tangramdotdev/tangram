use crate::prelude::*;

/// The values of the secrets that a command renders, read before the command is rendered.
#[derive(Clone, Default, derive_more::Debug)]
pub struct Values {
	#[debug(skip)]
	entries: Vec<(tg::Secret, String)>,
}

impl Values {
	#[must_use]
	pub fn new() -> Self {
		Self::default()
	}

	#[must_use]
	pub fn get(&self, secret: &tg::Secret) -> Option<&str> {
		self.entries
			.iter()
			.find(|(key, _)| key == secret)
			.map(|(_, value)| value.as_str())
	}

	#[must_use]
	pub fn contains(&self, secret: &tg::Secret) -> bool {
		self.get(secret).is_some()
	}

	pub fn insert(&mut self, secret: tg::Secret, value: String) {
		if !self.contains(&secret) {
			self.entries.push((secret, value));
		}
	}

	/// Read the value of each secret that the command renders.
	pub async fn read_with_instance<I>(instance: &I, secrets: Vec<tg::Secret>) -> tg::Result<Self>
	where
		I: tg::Instance,
	{
		let mut values = Self::new();
		for secret in secrets {
			if values.contains(&secret) {
				continue;
			}
			let value = secret.read_with_instance(instance).await?;
			values.insert(secret, value);
		}
		Ok(values)
	}
}
