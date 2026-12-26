use {
	crate::{Deserialize, Serde, Serialize},
	rquickjs as qjs,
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
	fn serialize<'javascript>(
		&self,
		ctx: &qjs::Ctx<'javascript>,
	) -> tg::Result<qjs::Value<'javascript>> {
		let value = deser_json::to_string(&self.0)
			.map_err(|error| tg::error!(!error, "failed to serialize the value"))?;
		ctx.json_parse(value).map_err(|error| {
			tg::error!(
				source = std::io::Error::other(error),
				"failed to parse the value in quickjs"
			)
		})
	}
}

impl<'javascript, T> Deserialize<'javascript> for Deser<T>
where
	T: deser::de::DeserializeOwned,
{
	fn deserialize(
		ctx: &qjs::Ctx<'javascript>,
		value: qjs::Value<'javascript>,
	) -> tg::Result<Self> {
		let Serde(value) = Serde::deserialize(ctx, value)?;
		let value = tangram_util::json::from_value(value)
			.map_err(|error| tg::error!(!error, "failed to deserialize the value from quickjs"))?;
		let value = Self(value);
		Ok(value)
	}
}

impl<'javascript, T> qjs::IntoJs<'javascript> for Deser<T>
where
	T: deser::Serialize,
{
	fn into_js(self, ctx: &qjs::Ctx<'javascript>) -> qjs::Result<qjs::Value<'javascript>> {
		self.serialize(ctx)
			.map_err(|error| qjs::Error::Io(std::io::Error::other(error)))
	}
}

impl<'javascript, T> qjs::FromJs<'javascript> for Deser<T>
where
	T: deser::de::DeserializeOwned,
{
	fn from_js(ctx: &qjs::Ctx<'javascript>, value: qjs::Value<'javascript>) -> qjs::Result<Self> {
		Self::deserialize(ctx, value).map_err(|error| qjs::Error::Io(std::io::Error::other(error)))
	}
}
