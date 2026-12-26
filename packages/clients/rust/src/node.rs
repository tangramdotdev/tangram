use {
	crate::prelude::*,
	tangram_util::serde::{is_default, is_false},
};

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
	serde::Serialize,
	tangram_serialize::Serialize,
)]
#[deser(deserialize_as = deser::adapters::FromInto<Input<T>>)]
pub struct Arg<T = tg::Id> {
	/// The path from the root, excluding the target.
	#[deser(skip_serializing_if = Vec::is_empty)]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "Vec::is_empty")]
	pub ancestors: Vec<tg::Id>,

	#[tangram_serialize(id = 0)]
	pub node: T,
}

// IDs and selectors are scalars or tagged variants, so they are distinct from the argument record.
#[derive(deser::Deserialize, serde::Deserialize, tangram_serialize::Deserialize)]
#[deser(untagged)]
#[serde(untagged)]
#[tangram_serialize(untagged)]
enum Input<T> {
	Bare(T),
	WithAncestors(Fields<T>),
}

#[derive(deser::Deserialize, serde::Deserialize, tangram_serialize::Deserialize)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
struct Fields<T> {
	#[deser(default)]
	#[serde(default)]
	#[tangram_serialize(default, id = 1)]
	ancestors: Vec<tg::Id>,

	#[tangram_serialize(id = 0)]
	node: T,
}

#[derive(
	Clone,
	Debug,
	Default,
	Eq,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
pub struct Ancestors {
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub create: bool,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	pub pull: AncestorsPull,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	derive_more::Display,
	derive_more::FromStr,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[display(rename_all = "snake_case")]
#[from_str(rename_all = "snake_case")]
#[deser(rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum AncestorsPull {
	#[tangram_serialize(id = 0)]
	Always,
	#[default]
	#[tangram_serialize(id = 1)]
	Missing,
	#[tangram_serialize(id = 2)]
	Never,
}

impl<T> Arg<T> {
	#[must_use]
	pub fn new(node: T, ancestors: Vec<tg::Id>) -> Self {
		Self { ancestors, node }
	}

	#[must_use]
	pub fn with_node(node: T) -> Self {
		Self::new(node, Vec::new())
	}

	#[must_use]
	pub fn node(&self) -> &T {
		&self.node
	}

	#[must_use]
	pub fn map<U>(self, f: impl FnOnce(T) -> U) -> Arg<U> {
		Arg::new(f(self.node), self.ancestors)
	}

	pub fn try_map<U, E>(self, f: impl FnOnce(T) -> Result<U, E>) -> Result<Arg<U>, E> {
		Ok(Arg::new(f(self.node)?, self.ancestors))
	}
}

impl<T> From<tg::Referent<T>> for Arg<T> {
	fn from(value: tg::Referent<T>) -> Self {
		Self::new(value.node, value.options.ancestors)
	}
}

impl<'de, T: serde::Deserialize<'de>> serde::Deserialize<'de> for Arg<T> {
	fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
		let input = <Input<T> as serde::Deserialize>::deserialize(deserializer)?;
		Ok(input.into())
	}
}

impl<'de, T: tangram_serialize::Deserialize<'de>> tangram_serialize::Deserialize<'de> for Arg<T> {
	fn deserialize(
		deserializer: &mut tangram_serialize::Deserializer<'de>,
	) -> std::io::Result<Self> {
		let input = deserializer.deserialize::<Input<T>>()?;
		Ok(input.into())
	}
}

impl<T> From<Input<T>> for Arg<T> {
	fn from(input: Input<T>) -> Self {
		match input {
			Input::Bare(node) => Self::with_node(node),
			Input::WithAncestors(fields) => Self::new(fields.node, fields.ancestors),
		}
	}
}

#[cfg(test)]
mod tests {
	use crate::prelude::*;

	#[test]
	fn node_arg_accepts_bare_and_hinted_ids() {
		let id = tg::Id::from(tg::blob::Id::new(b"blob"));
		let bare = tg::node::Arg::with_node(id.clone());
		let json = serde_json::to_value(&id).unwrap();
		assert_eq!(serde_json::from_value::<tg::node::Arg>(json).unwrap(), bare);
		let bytes = tangram_serialize::to_vec(&id).unwrap();
		assert_eq!(
			tangram_serialize::from_slice::<tg::node::Arg>(&bytes).unwrap(),
			bare
		);

		let ancestor = tg::file::Id::new(b"parent").into();
		let arg = tg::node::Arg::new(id, vec![ancestor]);
		let json = serde_json::to_value(&arg).unwrap();
		assert_eq!(serde_json::from_value::<tg::node::Arg>(json).unwrap(), arg);
		let bytes = tangram_serialize::to_vec(&arg).unwrap();
		assert_eq!(
			tangram_serialize::from_slice::<tg::node::Arg>(&bytes).unwrap(),
			arg
		);
	}
}
