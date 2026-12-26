#[cfg(test)]
mod tests;

#[derive(deser::Deserialize, deser::Serialize)]
#[deser(untagged)]
pub(crate) enum Position {
	Number(u64),
	String(String),
}

impl From<std::io::SeekFrom> for Position {
	fn from(value: std::io::SeekFrom) -> Self {
		let position = match value {
			std::io::SeekFrom::Current(value) => format!("current.{value}"),
			std::io::SeekFrom::End(value) => format!("end.{value}"),
			std::io::SeekFrom::Start(value) => format!("start.{value}"),
		};
		Self::String(position)
	}
}

impl TryFrom<Position> for std::io::SeekFrom {
	type Error = std::num::ParseIntError;
	fn try_from(value: Position) -> Result<Self, Self::Error> {
		let value = match value {
			Position::Number(value) => return Ok(Self::Start(value)),
			Position::String(value) => value,
		};
		match value.split_once('.') {
			Some(("current", value)) => value.parse().map(Self::Current),
			Some(("end", value)) => value.parse().map(Self::End),
			Some(("start", value)) => value.parse().map(Self::Start),
			_ => value.parse().map(Self::Start),
		}
	}
}

// Control streams carry both requests and responses. Only the request payload inherits strict decoding.
pub(crate) fn deserialize<'de, T: tangram_serialize::Deserialize<'de>>(
	deserializer: &mut tangram_serialize::Deserializer<'de>,
) -> std::io::Result<T> {
	let context = tangram_serialize::Context::builder()
		.deny_unknown_fields(true)
		.build();
	deserializer.deserialize_with_context(context)
}
