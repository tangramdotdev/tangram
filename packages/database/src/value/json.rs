use crate::{
	Value,
	value::{Deserialize, DeserializeAs, Serialize},
};

#[derive(Debug, Default, deser::Deserialize, deser::Serialize)]
#[deser(as = deser::adapters::TryFromIntoRef<String>)]
pub struct Json<T>(pub T);

impl<T: deser::Serialize> TryFrom<&Json<T>> for String {
	type Error = deser::Error;
	fn try_from(value: &Json<T>) -> Result<Self, Self::Error> {
		deser_json::to_string(&value.0)
	}
}

impl<T: deser::de::DeserializeOwned> TryFrom<String> for Json<T> {
	type Error = deser::Error;
	fn try_from(value: String) -> Result<Self, Self::Error> {
		deser_json::from_str(&value).map(Self)
	}
}

impl<T> Serialize for Json<T>
where
	T: deser::Serialize,
{
	fn serialize(&self) -> Result<Value, Box<dyn std::error::Error + Send + Sync + 'static>> {
		let json = String::try_from(self)?;
		Ok(Value::Text(json))
	}
}

impl<T> Deserialize for Json<T>
where
	T: deser::de::DeserializeOwned,
{
	fn deserialize(
		value: Value,
	) -> Result<Self, Box<dyn std::error::Error + Send + Sync + 'static>> {
		let json = value.try_unwrap_text()?;
		let value = Self::try_from(json)?;
		Ok(value)
	}
}

impl<T> DeserializeAs<T> for Json<T>
where
	T: deser::de::DeserializeOwned,
{
	fn deserialize_as(
		value: Value,
	) -> Result<T, Box<dyn std::error::Error + Send + Sync + 'static>> {
		let value = Self::deserialize(value)?;
		Ok(value.0)
	}
}
