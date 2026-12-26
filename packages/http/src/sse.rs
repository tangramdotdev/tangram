use {
	futures::{Stream, stream},
	tokio::io::{AsyncBufRead, AsyncBufReadExt as _},
};

#[cfg(test)]
mod tests;

#[derive(Clone, Debug, Default)]
pub struct Event {
	pub data: String,
	pub id: Option<String>,
	name: Option<String>,
	pub retry: Option<u64>,
	strict: bool,
}

impl Event {
	#[must_use]
	pub fn new(name: Option<&str>, data: String) -> Self {
		Self {
			data,
			name: name.map(str::to_owned),
			..Self::default()
		}
	}

	pub fn with_json<T: deser::Serialize + ?Sized>(
		name: Option<&str>,
		value: &T,
	) -> crate::Result<Self> {
		let data = deser_json::to_string(value)?;
		Ok(Self::new(name, data))
	}

	pub fn from_trailers(trailers: &http::HeaderMap) -> crate::Result<Self> {
		let name = trailers
			.get("x-tg-event")
			.ok_or("missing event")?
			.to_str()?;
		let data = match trailers.get("x-tg-data") {
			Some(data) => data.to_str()?.to_owned(),
			None if name == "end" => String::new(),
			None => return Err("missing data".into()),
		};
		Ok(Self::new(Some(name), data))
	}

	pub fn into_trailers(self) -> crate::Result<http::HeaderMap> {
		let mut trailers = http::HeaderMap::new();
		let name = self.name.ok_or("missing event")?;
		trailers.insert("x-tg-event", http::HeaderValue::from_str(&name)?);
		if name != "end" || !self.data.is_empty() {
			trailers.insert("x-tg-data", http::HeaderValue::from_str(&self.data)?);
		}
		Ok(trailers)
	}

	#[must_use]
	pub fn name(&self) -> Option<&str> {
		self.name.as_deref()
	}

	/// Decode JSON, rejecting unknown fields on events read from a request.
	pub fn json<'de, T: deser::Deserialize<'de>>(&'de self) -> crate::Result<T> {
		let value = if self.strict {
			tangram_util::json::from_str_strict(&self.data)?
		} else {
			deser_json::from_str(&self.data)?
		};
		Ok(value)
	}

	#[must_use]
	pub(crate) fn strict(mut self) -> Self {
		self.strict = true;
		self
	}
}

impl std::fmt::Display for Event {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		if let Some(event) = self.name.as_ref() {
			writeln!(f, "event: {event}")?;
		}
		for data in self.data.split('\n') {
			writeln!(f, "data: {data}")?;
		}
		writeln!(f)?;
		Ok(())
	}
}

pub fn decode(
	reader: impl AsyncBufRead + Unpin + Send + 'static,
) -> impl Stream<Item = std::io::Result<Event>> + Send {
	let lines = reader.lines();
	stream::try_unfold(lines, |mut lines| async move {
		let mut event = Event::default();
		let mut has_data = false;
		loop {
			let Some(line) = lines.next_line().await? else {
				return Ok(None);
			};
			if line.is_empty() {
				if !has_data && event.name.is_none() {
					continue;
				}
				if has_data {
					event.data.pop();
				}
				return Ok(Some((event, lines)));
			}
			if line.starts_with(':') {
				continue;
			}
			let (field, value) = if let Some((field, value)) = line.split_once(':') {
				let value = value.trim_prefix(' ');
				(field, value)
			} else {
				(line.as_str(), "")
			};
			match field {
				"data" => {
					has_data = true;
					event.data.push_str(value);
					event.data.push('\n');
				},
				"event" => {
					event.name = Some(value.to_owned());
				},
				"id" if !value.contains('\0') => {
					event.id = Some(value.to_owned());
				},
				"retry" => {
					if !value.is_empty()
						&& value.bytes().all(|byte| byte.is_ascii_digit())
						&& let Ok(retry) = value.parse::<u64>()
						&& retry < (1u64 << 53)
					{
						event.retry = Some(retry);
					}
				},
				_ => (),
			}
		}
	})
}
