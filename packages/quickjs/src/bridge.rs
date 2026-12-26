use {
	crate::{Deserialize, Serialize},
	bytes::Bytes,
	deser::{Atom, Event, de::DeserializeDriver},
	rquickjs::{self as qjs, FromJs as _},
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
	fn serialize<'javascript>(
		&self,
		ctx: &qjs::Ctx<'javascript>,
	) -> tg::Result<qjs::Value<'javascript>> {
		javascript::serialize(
			&self.0,
			|value: Value<'_, qjs::Value<'javascript>>| match value {
				Value::Array(values) => {
					let array = qjs::Array::new(ctx.clone()).map_err(error)?;
					for (index, value) in values.iter().enumerate() {
						array.set(index, value.clone()).map_err(error)?;
					}
					Ok(array.into_value())
				},
				Value::Object(entries) => {
					let object = qjs::Object::new(ctx.clone()).map_err(error)?;
					for [key, value] in entries {
						let property = qjs::object::Property::from(value.clone())
							.configurable()
							.enumerable()
							.writable();
						object.prop(key.clone(), property).map_err(error)?;
					}
					Ok(object.into_value())
				},
				Value::Atom(Atom::Null) => Ok(qjs::Value::new_null(ctx.clone())),
				Value::Atom(Atom::Bool(value)) => value.serialize(ctx),
				Value::Atom(Atom::F32(value)) => value.serialize(ctx),
				Value::Atom(Atom::F64(value)) => value.serialize(ctx),
				Value::Atom(Atom::U64(value)) => value.serialize(ctx),
				Value::Atom(Atom::I64(value)) => value.serialize(ctx),
				Value::Atom(Atom::Str(value) | Atom::Lexical(value)) => {
					value.into_owned().serialize(ctx)
				},
				Value::Atom(Atom::Char(value)) => value.to_string().serialize(ctx),
				Value::Atom(Atom::Bytes(value)) => Bytes::from(value.into_owned()).serialize(ctx),
				Value::Atom(_) => Err(tg::error!("unsupported javascript value")),
			},
			|error| tg::error!(!error, "failed to serialize the javascript value"),
		)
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
		let mut output = None;
		let mut driver = DeserializeDriver::new(&mut output);
		emit(ctx, value, &mut driver, 0)?;
		drop(driver);
		output
			.map(Self)
			.ok_or_else(|| tg::error!("expected a javascript value"))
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

fn emit<'javascript>(
	ctx: &qjs::Ctx<'javascript>,
	value: qjs::Value<'javascript>,
	driver: &mut DeserializeDriver<'_, 'static>,
	depth: usize,
) -> tg::Result<()> {
	// Bound traversal of cyclic JavaScript objects.
	if depth > 128 {
		return Err(tg::error!("the javascript value is nested too deeply"));
	}
	let event = if value.is_null() || value.is_undefined() {
		Event::from(())
	} else if let Some(value) = value.as_bool() {
		Event::from(value)
	} else if let Some(value) = value.as_int() {
		Event::from(i64::from(value))
	} else if let Some(value) = value.as_float() {
		javascript::number(value)
	} else if value.is_string() {
		let string = qjs::Coerced::<String>::from_js(ctx, value).map_err(error)?;
		Event::from(string.0)
	} else if let Some(array) = value.as_array() {
		driver.emit(Event::seq_start()).map_err(decode_error)?;
		for element in array.iter::<qjs::Value>() {
			emit(ctx, element.map_err(error)?, driver, depth + 1)?;
		}
		Event::SeqEnd
	} else if let Some(object) = value.as_object() {
		if object.is_typed_array::<u8>() {
			let bytes = Bytes::deserialize(ctx, value)?;
			Event::Atom(Atom::Bytes(deser::Bytes::new(bytes.to_vec())))
		} else {
			driver.emit(Event::map_start()).map_err(decode_error)?;
			for entry in object.props::<String, qjs::Value>() {
				let (key, item) = entry.map_err(error)?;
				driver.emit(key).map_err(decode_error)?;
				emit(ctx, item, driver, depth + 1)?;
			}
			Event::MapEnd
		}
	} else {
		return Err(tg::error!("unsupported javascript value"));
	};
	driver.emit(event).map_err(decode_error)?;
	Ok(())
}

fn decode_error(error: deser::Error) -> tg::Error {
	tg::error!(!error, "failed to deserialize the javascript value")
}

fn error(error: qjs::Error) -> tg::Error {
	tg::error!(
		source = std::io::Error::other(error),
		"failed to convert the javascript value"
	)
}
