use {
	crate::prelude::*,
	std::{collections::BTreeMap, path::Path},
};

#[cfg(test)]
mod tests;

/// The stem of the file name of the interface in a runtime package that configs which use the runtime have when they have no interface beside them, which is followed by the extension of the interface's language.
pub const RUNTIME_INTERFACE_FILE_STEM: &str = "config.tgi";

/// The config of a config module, which names the runtime that runs the module and the module's dependencies.
#[derive(Clone, Debug)]
pub struct Config {
	/// The args that precede the caller's args to the runtime.
	pub args: Vec<tg::Value>,

	/// The dependencies, by name.
	pub dependencies: BTreeMap<String, Dependency>,

	/// The metadata, such as the tag to publish the package with.
	pub metadata: Option<BTreeMap<String, tg::Value>>,

	/// The runtime.
	pub runtime: Dependency,
}

/// A dependency of a config module, as a specifier or as a map with a specifier and attributes.
#[derive(Clone, Debug, PartialEq)]
pub enum Dependency {
	Map {
		attributes: BTreeMap<String, String>,
		specifier: String,
	},
	String(String),
}

/// The format of a config module.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Format {
	Json,
	Toml,
	Yaml,
}

#[derive(deser::Deserialize)]
#[deser(deny_unknown_fields)]
struct Raw {
	#[deser(default)]
	args: Vec<RawValue>,

	#[deser(default)]
	dependencies: BTreeMap<String, RawDependency>,

	#[deser(default)]
	metadata: Option<BTreeMap<String, RawValue>>,

	runtime: RawDependency,
}

#[derive(deser::Deserialize)]
#[deser(untagged)]
enum RawValue {
	Array(Vec<RawValue>),
	Bool(bool),
	Map(BTreeMap<String, RawValue>),
	Null,
	Number(f64),
	// Keep the original atom to distinguish strings from TOML datetimes.
	String(deser::de::Recording),
}

#[derive(deser::Deserialize)]
#[deser(untagged)]
enum RawDependency {
	Map(RawDependencyMap),
	String(String),
}

#[derive(deser::Deserialize)]
#[deser(deny_unknown_fields)]
struct RawDependencyMap {
	#[deser(default)]
	attributes: BTreeMap<String, String>,

	specifier: String,
}

/// Get the stem of the file name of the interface beside a config, which is followed by the extension of the interface's language: `tangram.json` has `tangram.tgi`, and `foo.tg.json` has `foo.tgi`.
#[must_use]
pub fn interface_file_stem(path: impl AsRef<Path>) -> Option<String> {
	Format::for_path(path.as_ref())?;
	let name = path.as_ref().file_name()?.to_str()?;
	let stem = name.rsplit_once('.')?.0;
	let stem = stem.trim_suffix(".tg");
	Some(format!("{stem}.tgi"))
}

impl Config {
	/// Parse a config in a format, rejecting unknown keys and values that are not Tangram values.
	pub fn parse(text: &str, format: Format) -> tg::Result<Self> {
		Self::parse_with_range(text, format).map_err(|(error, _)| error)
	}

	/// Parse a config in a format, returning the range of the error in the text if it has one.
	pub fn parse_with_range(
		text: &str,
		format: Format,
	) -> std::result::Result<Self, (tg::Error, Option<tg::Range>)> {
		// Parse and validate the config.
		let raw: Raw = match format {
			Format::Json => deser_json::from_str(text),
			Format::Toml => deser_toml::from_str(text),
			Format::Yaml => deser_yaml::from_str(text),
		}
		.map_err(|error| {
			let range = error.offset().and_then(|offset| {
				tg::Range::try_from_byte_range_in_string(
					text,
					offset..offset,
					tg::position::Encoding::Utf8,
				)
			});
			(tg::error!(argument, !error, "invalid config"), range)
		})?;

		// Convert the config.
		let args = raw
			.args
			.into_iter()
			.map(tg::Value::try_from)
			.collect::<tg::Result<_>>()
			.map_err(|error| (error, None))?;
		let dependencies = raw
			.dependencies
			.into_iter()
			.map(|(name, dependency)| (name, dependency.into()))
			.collect();
		let metadata = raw
			.metadata
			.map(|metadata| {
				metadata
					.into_iter()
					.map(|(key, value)| Ok((key, tg::Value::try_from(value)?)))
					.collect::<tg::Result<_>>()
			})
			.transpose()
			.map_err(|error| (error, None))?;
		let runtime = raw.runtime.into();
		let config = Self {
			args,
			dependencies,
			metadata,
			runtime,
		};

		Ok(config)
	}
}

impl Dependency {
	/// Get the import of the dependency.
	pub fn import(&self) -> tg::Result<tg::module::Import> {
		let (specifier, attributes) = match self {
			Self::Map {
				attributes,
				specifier,
			} => (specifier.as_str(), Some(attributes.clone())),
			Self::String(specifier) => (specifier.as_str(), None),
		};
		tg::module::Import::with_specifier_and_attributes(specifier, attributes)
			.map_err(|error| tg::error!(argument, !error, %specifier, "invalid dependency"))
	}
}

impl Format {
	/// Get the format of a config module's kind.
	#[must_use]
	pub fn for_kind(kind: tg::module::Kind) -> Option<Self> {
		match kind {
			tg::module::Kind::Json => Some(Self::Json),
			tg::module::Kind::Toml => Some(Self::Toml),
			tg::module::Kind::Yaml => Some(Self::Yaml),
			_ => None,
		}
	}

	/// Get the kind of a config module in the format.
	#[must_use]
	pub fn kind(self) -> tg::module::Kind {
		match self {
			Self::Json => tg::module::Kind::Json,
			Self::Toml => tg::module::Kind::Toml,
			Self::Yaml => tg::module::Kind::Yaml,
		}
	}

	/// Get the format of a config module from its path.
	#[must_use]
	pub fn for_path(path: impl AsRef<Path>) -> Option<Self> {
		let name = path.as_ref().file_name()?.to_str()?;
		let format = if name == "tangram.json" || name.ends_with(".tg.json") {
			Self::Json
		} else if name == "tangram.toml" || name.ends_with(".tg.toml") {
			Self::Toml
		} else if name == "tangram.yaml" || name.ends_with(".tg.yaml") {
			Self::Yaml
		} else {
			return None;
		};
		Some(format)
	}
}

impl From<RawDependency> for Dependency {
	fn from(value: RawDependency) -> Self {
		match value {
			RawDependency::Map(map) => Self::Map {
				attributes: map.attributes,
				specifier: map.specifier,
			},
			RawDependency::String(specifier) => Self::String(specifier),
		}
	}
}

impl TryFrom<RawValue> for tg::Value {
	type Error = tg::Error;

	fn try_from(value: RawValue) -> tg::Result<Self> {
		let value = match value {
			RawValue::Array(values) => Self::Array(
				values
					.into_iter()
					.map(Self::try_from)
					.collect::<tg::Result<_>>()?,
			),
			RawValue::Bool(value) => Self::Bool(value),
			RawValue::Map(values) => Self::Map(
				values
					.into_iter()
					.map(|(key, value)| Ok((key, Self::try_from(value)?)))
					.collect::<tg::Result<_>>()?,
			),
			RawValue::Null => Self::Null,
			RawValue::Number(value) => Self::Number(value),
			RawValue::String(value) => {
				let value = value
					.as_str()
					.ok_or_else(|| tg::error!(argument, "expected a string"))?;
				Self::String(value.to_owned())
			},
		};
		Ok(value)
	}
}
