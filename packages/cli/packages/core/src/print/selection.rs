use {indexmap::IndexMap, serde_json::Value, tangram_client::prelude::*};

mod schema;

pub use schema::*;

pub(super) type Properties = IndexMap<&'static str, Value>;

#[derive(Clone, Debug, Default)]
pub struct Selection {
	all: bool,
	names: Option<Vec<&'static str>>,
	schema: &'static [&'static str],
	source: Source,
}

#[derive(Clone, Copy, Debug, Default)]
struct Source {
	aliases: &'static [(&'static str, &'static str)],
	compact: &'static [&'static str],
	payload: Option<&'static str>,
	rows: Rows,
	scalar: bool,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum Rows {
	Flatten,

	Nested(&'static str),

	#[default]
	Plain,
}

impl Selection {
	#[must_use]
	pub fn names(&self) -> Option<&[&'static str]> {
		self.names.as_deref()
	}

	#[must_use]
	pub fn is_explicit(&self) -> bool {
		self.all || self.names.is_some()
	}

	#[must_use]
	pub fn expand(&self) -> bool {
		self.all
			|| self
				.names()
				.is_some_and(|names| names != self.source.compact)
	}

	fn with_names(self, all: bool, names: Option<Vec<&'static str>>) -> tg::Result<Self> {
		if let Some(names) = &names {
			for (index, name) in names.iter().enumerate() {
				if !self.schema.contains(name) {
					return Err(tg::error!(%name, "unknown property"));
				}
				if names[..index].contains(name) {
					return Err(tg::error!(%name, "duplicate selection"));
				}
			}
		}
		Ok(Self { all, names, ..self })
	}

	pub(super) fn properties<T: serde::Serialize + ?Sized>(
		&self,
		value: &T,
		names: &[&'static str],
	) -> tg::Result<Properties> {
		let value = serde_json::to_value(value)
			.map_err(|error| tg::error!(!error, "failed to serialize the selected properties"))?;
		Ok(self.item(&value, names))
	}

	pub(super) fn table_names(&self) -> Option<&[&'static str]> {
		self.names().or_else(|| self.all.then_some(self.schema))
	}

	pub(super) fn project<T: serde::Serialize + ?Sized>(
		&self,
		value: &T,
		names: &[&'static str],
	) -> tg::Result<Vec<Properties>> {
		let value = serde_json::to_value(value)
			.map_err(|error| tg::error!(!error, "failed to serialize the selected properties"))?;
		let items = match self.source.rows {
			Rows::Nested(key) => &value[key],
			_ => &value,
		};
		let items = items
			.as_array()
			.ok_or_else(|| tg::error!("expected a list of items"))?;
		let mut rows = Vec::with_capacity(items.len());
		for item in items {
			if self.source.rows == Rows::Flatten
				&& let Some(items) = item.as_array()
			{
				rows.extend(items.iter().map(|item| self.item(item, names)));
			} else {
				rows.push(self.item(item, names));
			}
		}
		Ok(rows)
	}

	pub(super) fn item(&self, item: &Value, names: &[&'static str]) -> Properties {
		let payload = self
			.source
			.payload
			.and_then(|key| item.get(key))
			.unwrap_or(item);
		names
			.iter()
			.filter_map(|&name| {
				let value = if self.source.scalar {
					item
				} else {
					self.source
						.aliases
						.iter()
						.filter(|(alias, _)| *alias == name)
						.find_map(|(_, path)| item.pointer(path))
						.or_else(|| payload.get(name))?
				};
				Some((name, value.clone()))
			})
			.collect()
	}
}
