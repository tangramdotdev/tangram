use deser::{
	Atom, Error, ErrorKind, Event,
	ser::{Layer, Next},
};

#[derive(Default)]
struct Check {
	depth: usize,
	empty: bool,
}

struct IndexedQuery;

pub fn from_str<'de, T: deser::Deserialize<'de>>(query: &'de str) -> Result<T, Error> {
	from_str_inner(query, false)
}

pub fn from_str_strict<'de, T: deser::Deserialize<'de>>(query: &'de str) -> Result<T, Error> {
	from_str_inner(query, true)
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

/// Serialize a query and percent-encode only the characters that a query requires, so that characters such as `/` and `:` stay readable in references and lockfiles.
pub fn to_string_minimal<T: deser::Serialize + ?Sized>(value: &T) -> Result<String, deser::Error> {
	let query = to_string(value)?;
	let mut parts = query.split('%');
	let mut output = parts.next().unwrap_or_default().to_owned();
	for part in parts {
		let (hex, rest) = part.split_at(2);
		let byte = u8::from_str_radix(hex, 16).unwrap();
		let required = matches!(
			byte,
			b'"' | b'#' | b'%' | b'&' | b'+' | b'<' | b'=' | b'>' | b'[' | b']'
		);
		if byte.is_ascii_graphic() && !required {
			output.push(char::from(byte));
		} else {
			output.push('%');
			output.push_str(hex);
		}
		output.push_str(rest);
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

// Indexed arrays already contain a sequence. Treating its key as repeated would add another level around untagged elements.
impl deser::de::Layer for IndexedQuery {
	fn event<'de>(
		&mut self,
		event: deser::de::LayerEvent<'_, 'de>,
		next: &mut deser::de::Next<'_, 'de>,
	) -> Result<(), deser::Error> {
		let deser::Event::MapStart(shape) = event.event() else {
			return next.emit(event);
		};
		let mut shape = *shape;
		shape.set_multimap(false);
		next.emit(deser::de::LayerEvent::new(deser::Event::MapStart(shape)))
	}
}

fn from_str_inner<'de, T: deser::Deserialize<'de>>(
	query: &'de str,
	strict: bool,
) -> Result<T, Error> {
	deser_urlencoded::Deserializer::from_str(query).deserialize_with(|driver| {
		if strict {
			driver.set_context(deser::Context::with(deser::de::UnknownFields::Error));
		}
		if query.contains('[') || query.contains("%5B") || query.contains("%5b") {
			driver.push_layer(IndexedQuery);
		}
	})
}
