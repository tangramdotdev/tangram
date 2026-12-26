use {crate::prelude::*, tangram_util::serde::is_default};

#[derive(
	Clone,
	Debug,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Named<T> {
	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "is_default")]
	pub name: tg::Name,

	#[tangram_serialize(id = 0)]
	pub node: T,
}

impl<T> Named<T> {
	#[must_use]
	pub fn new(node: T, name: tg::Name) -> Self {
		Self { name, node }
	}

	#[must_use]
	pub fn with_node(node: T) -> Self {
		Self::new(node, tg::Name::default())
	}

	pub fn map<U>(self, f: impl FnOnce(T) -> U) -> Named<U> {
		Named::new(f(self.node), self.name)
	}

	pub fn try_map<U, E>(self, f: impl FnOnce(T) -> Result<U, E>) -> Result<Named<U>, E> {
		Ok(Named::new(f(self.node)?, self.name))
	}

	pub fn inherit<U>(&mut self, parent: &Named<U>) {
		self.name.inherit(&parent.name);
	}
}

#[cfg(test)]
mod tests {
	use crate::prelude::*;

	#[test]
	fn named_error_source_roundtrip() {
		let value = serde_json::json!({
			"source": {
				"name": { "custom": "compile", "path": "src/main.ts" },
				"node": { "message": "failed" }
			}
		});
		let error: tg::error::Data = serde_json::from_value(value.clone()).unwrap();
		let bytes = tangram_serialize::to_vec(&error).unwrap();
		let error: tg::error::Data = tangram_serialize::from_slice(&bytes).unwrap();
		assert_eq!(serde_json::to_value(error).unwrap(), value);
	}
}
