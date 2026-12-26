#[cfg(test)]
mod tests;

// Let serde_with compose a remote Serde derive inside containers without changing the public field type.
macro_rules! deserialize_as {
	($arg:ident, $value:ident) => {
		impl<'de> serde_with::DeserializeAs<'de, $value> for $arg {
			fn deserialize_as<D: serde::Deserializer<'de>>(
				deserializer: D,
			) -> Result<$value, D::Error> {
				Self::deserialize(deserializer)
			}
		}
	};
}

pub(crate) use deserialize_as;

// Control streams carry both requests and responses. Only the request payload inherits strict decoding.
pub(crate) fn deserialize<'de, T: tangram_serialize::Deserialize<'de>>(
	deserializer: &mut tangram_serialize::Deserializer<'de>,
) -> std::io::Result<T> {
	let context = tangram_serialize::Context::builder()
		.deny_unknown_fields(true)
		.build();
	deserializer.deserialize_with_context(context)
}
