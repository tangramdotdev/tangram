pub use self::{
	data::Data,
	handle::{Array, Map, Value as Handle},
	parse::parse,
};

pub mod data;
pub mod handle;
pub mod load;
pub mod parse;
pub mod print;
pub mod store;

#[derive(Clone, Copy, Debug)]
pub struct Config {
	pub load_concurrency: usize,
}

impl Default for Config {
	fn default() -> Self {
		Self {
			load_concurrency: 16,
		}
	}
}

fn command_arg_fields(value: &crate::Value) -> Option<(&str, &crate::Value)> {
	let crate::Value::Map(map) = value else {
		return None;
	};
	let crate::Value::String(kind) = map.get("kind")? else {
		return None;
	};
	if map.len() != 2 || !matches!(kind.as_str(), "string" | "value") {
		return None;
	}
	Some((kind, map.get("value")?))
}
