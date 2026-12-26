use {
	crate::{Deserialize, Serialize},
	bytes::Bytes,
	deser::{Atom, Event, de::DeserializeDriver},
	std::ops::Deref,
	tangram_client::prelude::*,
	tangram_util::javascript::{self, Value},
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
		javascript::serialize(
			&self.0,
			|value: Value<'_, v8::Local<'s, v8::Value>>| match value {
				Value::Array(values) => Ok(v8::Array::new_with_elements(scope, values).into()),
				Value::Object(entries) => {
					let object = v8::Object::new(scope);
					for [key, value] in entries {
						let key = key
							.to_string(scope)
							.ok_or_else(|| tg::error!("invalid object key"))?;
						if object.create_data_property(scope, key.into(), *value) != Some(true) {
							return Err(tg::error!("failed to set the object property"));
						}
					}
					Ok(object.into())
				},
				Value::Atom(Atom::Null) => Ok(v8::null(scope).into()),
				Value::Atom(Atom::Bool(value)) => value.serialize(scope),
				Value::Atom(Atom::F32(value)) => value.serialize(scope),
				Value::Atom(Atom::F64(value)) => value.serialize(scope),
				Value::Atom(Atom::U64(value)) => value.serialize(scope),
				Value::Atom(Atom::I64(value)) => value.serialize(scope),
				Value::Atom(Atom::Str(value) | Atom::Lexical(value)) => {
					value.into_owned().serialize(scope)
				},
				Value::Atom(Atom::Char(value)) => value.to_string().serialize(scope),
				Value::Atom(Atom::Bytes(value)) => Bytes::from(value.into_owned()).serialize(scope),
				Value::Atom(_) => Err(tg::error!("unsupported javascript value")),
			},
			|error| tg::error!(!error, "failed to serialize the javascript value"),
		)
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
		let mut output = None;
		let mut driver = DeserializeDriver::new(&mut output);
		emit(scope, value, &mut driver, 0)?;
		drop(driver);
		output
			.map(Self)
			.ok_or_else(|| tg::error!("expected a javascript value"))
	}
}

fn emit<'s>(
	scope: &mut v8::PinScope<'s, '_>,
	value: v8::Local<'s, v8::Value>,
	driver: &mut DeserializeDriver<'_, 'static>,
	depth: usize,
) -> tg::Result<()> {
	// Bound traversal of cyclic JavaScript objects.
	if depth > 128 {
		return Err(tg::error!("the javascript value is nested too deeply"));
	}
	let event = if value.is_null_or_undefined() {
		Event::from(())
	} else if value.is_boolean() {
		Event::from(value.boolean_value(scope))
	} else if value.is_number() {
		javascript::number(f64::deserialize(scope, value)?)
	} else if value.is_string() {
		Event::from(value.to_rust_string_lossy(scope))
	} else if value.is_uint8_array() {
		let bytes = Bytes::deserialize(scope, value)?;
		Event::Atom(Atom::Bytes(deser::Bytes::new(bytes.to_vec())))
	} else if let Ok(array) = v8::Local::<v8::Array>::try_from(value) {
		driver.emit(Event::seq_start()).map_err(decode_error)?;
		for index in 0..array.length() {
			let element = array
				.get_index(scope, index)
				.ok_or_else(|| tg::error!("failed to read the array element"))?;
			emit(scope, element, driver, depth + 1)?;
		}
		Event::SeqEnd
	} else if let Ok(object) = v8::Local::<v8::Object>::try_from(value) {
		let args = v8::GetPropertyNamesArgsBuilder::new()
			.key_conversion(v8::KeyConversionMode::ConvertToString)
			.build();
		let keys = object
			.get_own_property_names(scope, args)
			.ok_or_else(|| tg::error!("failed to read the object keys"))?;
		driver.emit(Event::map_start()).map_err(decode_error)?;
		for index in 0..keys.length() {
			let key = keys
				.get_index(scope, index)
				.ok_or_else(|| tg::error!("failed to read the object key"))?;
			driver
				.emit(key.to_rust_string_lossy(scope))
				.map_err(decode_error)?;
			let item = object
				.get(scope, key)
				.ok_or_else(|| tg::error!("failed to read the object property"))?;
			emit(scope, item, driver, depth + 1)?;
		}
		Event::MapEnd
	} else {
		return Err(tg::error!("unsupported javascript value"));
	};
	driver.emit(event).map_err(decode_error)?;
	Ok(())
}

fn decode_error(error: deser::Error) -> tg::Error {
	tg::error!(!error, "failed to deserialize the javascript value")
}
