use {
	crate::{Deserialize, Serde, Serialize},
	std::ops::Deref,
	tangram_client::prelude::*,
};

#[derive(Clone, Debug)]
pub struct Deser<T>(pub T);

impl<T> Deref for Deser<T> {
	type Target = T;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl<T> Serialize for Deser<T>
where
	T: deser::Serialize,
{
	fn serialize<'s>(
		&self,
		scope: &mut v8::PinScope<'s, '_>,
	) -> tg::Result<v8::Local<'s, v8::Value>> {
		let value = deser_json::to_string(&self.0)
			.map_err(|error| tg::error!(!error, "failed to serialize the value"))?;
		let value = v8::String::new(scope, &value)
			.ok_or_else(|| tg::error!("failed to create the JSON string"))?;
		v8::json::parse(scope, value).ok_or_else(|| tg::error!("failed to parse the value in v8"))
	}
}

impl<'s, T> Deserialize<'s> for Deser<T>
where
	T: deser::de::DeserializeOwned + 's,
{
	fn deserialize(
		scope: &mut v8::PinScope<'s, '_>,
		value: v8::Local<'s, v8::Value>,
	) -> tg::Result<Self> {
		let Serde(value) = Serde::deserialize(scope, value)?;
		let value = tangram_util::json::from_value(value)
			.map_err(|error| tg::error!(!error, "failed to deserialize the value from v8"))?;
		let value = Self(value);
		Ok(value)
	}
}
