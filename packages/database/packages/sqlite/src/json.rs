use rusqlite as sqlite;

#[derive(Debug, Default)]
pub struct Json<T>(pub T);

impl<T> sqlite::types::ToSql for Json<T>
where
	T: deser::Serialize,
{
	fn to_sql(&self, assign: sqlite::types::Assign) -> sqlite::Result<()> {
		let json = deser_json::to_string(&self.0)
			.map_err(|error| sqlite::Error::ToSqlConversionFailure(error.into()))?;
		assign.assign_transient_text(json)
	}
}

impl<T> sqlite::types::FromSql for Json<T>
where
	T: deser::de::DeserializeOwned,
{
	fn column_result(value: sqlite::types::ValueRef) -> sqlite::types::FromSqlResult<Self> {
		let json = value.as_str()?;
		let value = deser_json::from_str(json)
			.map_err(|error| sqlite::types::FromSqlError::Other(error.into()))?;
		Ok(Self(value))
	}
}
