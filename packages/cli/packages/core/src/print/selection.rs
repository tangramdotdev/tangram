use {deser_value::Value, indexmap::IndexMap, tangram_client::prelude::*};

mod schema;

pub(super) type Properties = IndexMap<&'static str, Value>;

#[derive(Clone, Debug, Default)]
pub struct Selection {
	all: bool,
	names: Option<Vec<&'static str>>,
	schema: &'static [&'static str],
	source: Source,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Source {
	pub aliases: &'static [(&'static str, &'static [&'static str])],
	pub payload: Option<&'static str>,
	pub row_header: Option<&'static str>,
	pub rows: Rows,
	pub scalar: bool,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Rows {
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

	pub(super) fn properties<T: deser::Serialize + ?Sized>(
		&self,
		value: &T,
		names: &[&'static str],
	) -> tg::Result<Properties> {
		let value = deser_value::to_value(&value)
			.map_err(|error| tg::error!(!error, "failed to serialize the selected properties"))?;
		Ok(self.item(&value, names))
	}

	pub(super) fn table_names(&self) -> Option<&[&'static str]> {
		self.names().or_else(|| self.all.then_some(self.schema))
	}

	pub(super) fn project<T: deser::Serialize + ?Sized>(
		&self,
		value: &T,
		names: &[&'static str],
	) -> tg::Result<Vec<Properties>> {
		let value = deser_value::to_value(&value)
			.map_err(|error| tg::error!(!error, "failed to serialize the selected properties"))?;
		let items = match self.source.rows {
			Rows::Nested(key) => &value[key],
			_ => &value,
		};
		let items = items
			.as_seq()
			.ok_or_else(|| tg::error!("expected a list of items"))?;
		let mut rows = Vec::with_capacity(items.len());
		for item in items {
			if self.source.rows == Rows::Flatten
				&& let Some(items) = item.as_seq()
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
		self.source
			.row_header
			.into_iter()
			.chain(names.iter().copied())
			.filter_map(|name| {
				let value = if self.source.scalar {
					item
				} else {
					self.source
						.aliases
						.iter()
						.filter(|(alias, _)| *alias == name)
						.find_map(|(_, path)| {
							path.iter().try_fold(item, |value, &key| value.get(key))
						})
						.or_else(|| payload.get(name))
						.or_else(|| item.get(name))?
				};
				Some((name, value.clone()))
			})
			.collect()
	}
}

impl super::Options {
	/// Validate the command's selection, including names passed by a parent command.
	pub fn select(
		&mut self,
		schema: &'static [&'static str],
		source: Source,
		all: bool,
		names: Option<Vec<&'static str>>,
	) -> tg::Result<()> {
		let all = all || self.selection.all;
		let names = names.or_else(|| self.selection.names.take());
		if self.raw && (all || names.is_some()) {
			return Err(tg::error!(
				"cannot combine --raw with field or column selection"
			));
		}
		if let Some(names) = &names {
			for (index, name) in names.iter().enumerate() {
				if !schema.contains(name) {
					return Err(tg::error!(%name, "unknown property"));
				}
				if names[..index].contains(name) {
					return Err(tg::error!(%name, "duplicate selection"));
				}
			}
		}
		self.selection = Selection {
			all,
			names,
			schema,
			source,
		};
		Ok(())
	}
}

#[cfg(test)]
mod tests {
	use super::{Selection, Source};

	#[test]
	fn selected_fields_preserve_null_and_omit_missing_values() {
		let source = Source {
			aliases: &[("name", &["process", "name"])],
			..Default::default()
		};
		let selection = Selection {
			source,
			..Default::default()
		};
		let value = deser_value::value!({"id": 1, "process": {"name": null}});
		let fields = selection
			.properties(&value, &["name", "missing", "id"])
			.unwrap();
		assert_eq!(
			deser_json::to_string(&fields).unwrap(),
			r#"{"name":null,"id":1}"#
		);
	}
}
