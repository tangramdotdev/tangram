use deser::{
	Atom, Error, ErrorKind, Event,
	ser::{Layer, Next},
};

#[derive(Default)]
struct Check {
	depth: usize,
	empty: bool,
}

pub fn to_string<T: deser::Serialize + ?Sized>(value: &T) -> Result<String, deser::Error> {
	let query = deser_urlencoded::SerializerConfig::builder()
		.arrays(deser_urlencoded::ArrayFormat::Indices)
		.build()
		.to_string_with(value, |driver| driver.push_layer(Check::default()))?;
	if !query.contains("%5B") {
		return Ok(query);
	}

	// Keep the brackets in nested keys literal and preserve the encoding of values.
	let mut output = String::with_capacity(query.len());
	for pair in query.split('&') {
		if !output.is_empty() {
			output.push('&');
		}
		let (key, value) = pair.split_at(pair.find('=').unwrap_or(pair.len()));
		output.push_str(&key.replace("%5B", "[").replace("%5D", "]"));
		output.push_str(value);
	}
	Ok(output)
}

// Query strings have no entry for a nested empty collection or an explicit null.
// Return an error so the HTTP builder can preserve the argument in the body.
impl Layer for Check {
	fn event(&mut self, event: Event<'_>, next: &mut Next<'_>) -> Result<(), Error> {
		match &event {
			Event::MapStart(_) | Event::SeqStart(_) => {
				self.depth += 1;
				self.empty = true;
			},
			Event::MapEnd | Event::SeqEnd => {
				self.depth -= 1;
				if self.empty && self.depth > 0 {
					return Err(Error::new(
						ErrorKind::UnsupportedType,
						"cannot encode an empty collection in a query",
					));
				}
				self.empty = false;
			},
			Event::Atom(Atom::Null) => {
				return Err(Error::new(
					ErrorKind::UnsupportedType,
					"cannot encode null in a query",
				));
			},
			Event::Atom(_) => self.empty = false,
		}
		next.emit(event)
	}
}
