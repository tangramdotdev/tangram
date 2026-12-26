use {
	deser::{Atom, Error, ErrorKind, Event, Serialize, ser::SerializeDriver},
	num::ToPrimitive as _,
};

/// A JavaScript value whose children have already been created by the engine.
pub enum Value<'a, T> {
	Array(&'a [T]),
	Atom(Atom<'a>),
	Object(&'a [[T; 2]]),
}

/// Preserve integral JavaScript numbers as integers while retaining negative zero.
#[must_use]
pub fn number(value: f64) -> Event<'static> {
	if value.fract() == 0.0 && !(value == 0.0 && value.is_sign_negative()) {
		value
			.to_i64()
			.map(Event::from)
			.or_else(|| value.to_u64().map(Event::from))
			.unwrap_or_else(|| Event::from(value))
	} else {
		Event::from(value)
	}
}

/// Build engine values directly from the serializer's events.
pub fn serialize<T, E>(
	input: &impl Serialize,
	mut create: impl FnMut(Value<'_, T>) -> Result<T, E>,
	error: impl Fn(Error) -> E,
) -> Result<T, E> {
	let mut driver = SerializeDriver::new(input);
	let mut values = Vec::new();
	let mut starts = Vec::new();
	while let Some((event, _, _)) = driver.next().map_err(&error)? {
		let value = match event {
			Event::MapStart(_) | Event::SeqStart(_) => {
				starts.push(values.len());
				continue;
			},
			Event::MapEnd | Event::SeqEnd => {
				let start = starts.pop().ok_or_else(|| {
					error(Error::new(
						ErrorKind::InvalidValue,
						"unexpected end of a container",
					))
				})?;
				let children = &values[start..];
				let value = if matches!(event, Event::SeqEnd) {
					create(Value::Array(children))?
				} else {
					let (entries, rest) = children.as_chunks::<2>();
					if !rest.is_empty() {
						return Err(error(Error::new(
							ErrorKind::InvalidValue,
							"missing a map value",
						)));
					}
					create(Value::Object(entries))?
				};
				values.truncate(start);
				value
			},
			Event::Atom(Atom::Ext(value)) => create(Value::Atom(value.fallback()))?,
			Event::Atom(Atom::Implicit(value)) => create(Value::Atom(value.value().to_atom()))?,
			Event::Atom(atom) => create(Value::Atom(atom))?,
		};
		values.push(value);
	}
	values
		.pop()
		.ok_or_else(|| error(Error::new(ErrorKind::InvalidValue, "expected a value")))
}
