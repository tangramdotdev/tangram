use {
	crate::{
		Value,
		value::{Deserialize, Serialize},
	},
	bytes::Bytes,
	deser::{
		Atom, Event,
		de::{DeserializeDriver, DeserializeOwned},
		ser::SerializeDriver,
	},
	std::ops::Deref,
};

type Error = Box<dyn std::error::Error + Send + Sync>;

pub struct Deser<T>(pub T);

impl<T> Deref for Deser<T> {
	type Target = T;
	fn deref(&self) -> &T {
		&self.0
	}
}

impl<T: deser::Serialize> Serialize for Deser<T> {
	fn serialize(&self) -> Result<Value, Error> {
		let mut driver = SerializeDriver::new(&self.0);
		let Some((Event::Atom(atom), _, _)) = driver.next()? else {
			return Err("expected a scalar database value".into());
		};
		let value = match atom {
			Atom::Null => Value::Null,
			Atom::Bool(value) => Value::Integer(value.into()),
			Atom::I64(value) => Value::Integer(value),
			Atom::U64(value) => Value::Integer(value.try_into()?),
			Atom::F32(value) => Value::Real(value.into()),
			Atom::F64(value) => Value::Real(value),
			Atom::Char(value) => Value::Text(value.into()),
			Atom::Str(value) => Value::Text(value.to_string()),
			Atom::Bytes(value) => Value::Blob(Bytes::from(value.into_owned())),
			_ => return Err("unsupported database value".into()),
		};
		Ok(value)
	}
}

impl<T: DeserializeOwned> Deserialize for Deser<T> {
	fn deserialize(value: Value) -> Result<Self, Error> {
		let atom = match value {
			Value::Null => Atom::Null,
			Value::Text(value) => Atom::Str(value.into()),
			Value::Integer(value) => Atom::I64(value),
			Value::Real(value) => Atom::F64(value),
			Value::Blob(value) => Atom::Bytes(deser::Bytes::new(value.to_vec())),
		};
		// SQL stores booleans as integers.
		let value = match atom {
			Atom::I64(value) => decode(Atom::I64(value))
				.or_else(|error| decode(Atom::Bool(value > 0)).map_err(|_| error))?,
			atom => decode(atom)?,
		};
		Ok(Self(value))
	}
}

fn decode<T: DeserializeOwned>(atom: Atom<'_>) -> Result<T, Error> {
	let mut output = None;
	DeserializeDriver::new(&mut output).emit(atom)?;
	output.ok_or_else(|| "expected a database value".into())
}
