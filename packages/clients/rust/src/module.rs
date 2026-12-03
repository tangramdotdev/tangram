use {
	crate::prelude::*,
	std::path::{Path, PathBuf},
};

pub use self::{
	config::Config,
	data::Module as Data,
	handle::{Location, Module as Handle, Source},
	import::Import,
};

#[cfg(test)]
mod tests;

pub mod config;
pub mod data;
pub mod handle;
pub mod import;
pub mod interface;
pub mod load;
pub mod resolve;

/// The possible file names for the root module in a package.
pub const ROOT_MODULE_FILE_NAMES: &[&str] = &[
	"tangram.js",
	"tangram.json",
	"tangram.py",
	"tangram.toml",
	"tangram.ts",
	"tangram.yaml",
];

/// The file name of a lockfile.
pub const LOCKFILE_FILE_NAME: &str = "tangram.lock";

#[derive(
	Clone,
	Copy,
	Debug,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	derive_more::Display,
	serde_with::DeserializeFromStr,
	serde_with::SerializeDisplay,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[display(rename_all = "snake_case")]
pub enum Kind {
	#[tangram_serialize(id = 4)]
	Artifact,

	#[tangram_serialize(id = 5)]
	Blob,

	#[tangram_serialize(id = 10)]
	Command,

	#[tangram_serialize(id = 6)]
	Directory,

	#[tangram_serialize(id = 11)]
	Error,

	#[tangram_serialize(id = 7)]
	File,

	#[tangram_serialize(id = 9)]
	Graph,

	#[tangram_serialize(id = 16)]
	InterfaceJson,

	#[tangram_serialize(id = 17)]
	InterfacePython,

	#[tangram_serialize(id = 18)]
	#[display("interface_typescript")]
	InterfaceTypeScript,

	#[tangram_serialize(id = 0)]
	#[display("javascript")]
	JavaScript,

	#[tangram_serialize(id = 13)]
	Json,

	#[tangram_serialize(id = 3)]
	Object,

	#[tangram_serialize(id = 12)]
	Python,

	#[tangram_serialize(id = 8)]
	Symlink,

	#[tangram_serialize(id = 14)]
	Toml,

	#[tangram_serialize(id = 1)]
	#[display("typescript")]
	TypeScript,

	#[tangram_serialize(id = 2)]
	#[display("typescript_declaration")]
	TypeScriptDeclaration,

	#[tangram_serialize(id = 15)]
	Yaml,
}

pub fn module_kind_for_path(path: impl AsRef<Path>) -> tg::Result<tg::module::Kind> {
	let path = path.as_ref();
	let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
		return Err(tg::error!(path = %path.display(), "invalid path"));
	};
	if name.ends_with(".d.ts") {
		Ok(tg::module::Kind::TypeScriptDeclaration)
	} else if name == "tangram.js" || name.ends_with(".tg.js") {
		Ok(tg::module::Kind::JavaScript)
	} else if name == "tangram.ts" || name.ends_with(".tg.ts") {
		Ok(tg::module::Kind::TypeScript)
	} else if name == "tangram.py" || name.ends_with(".tg.py") {
		Ok(tg::module::Kind::Python)
	} else if let Some(format) = tg::module::config::Format::for_path(path) {
		Ok(format.kind())
	} else if let Some(language) = tg::interface::Language::for_path(path) {
		Ok(language.kind())
	} else {
		Err(tg::error!(path = %path.display(), "unknown or missing file extension"))
	}
}

#[must_use]
pub fn is_module_path(path: &Path) -> bool {
	let Some(name) = path.file_name() else {
		return false;
	};
	let Some(name) = name.to_str() else {
		return false;
	};
	tg::module::ROOT_MODULE_FILE_NAMES.contains(&name)
		|| [
			".tg.js",
			".tg.json",
			".tg.py",
			".tg.toml",
			".tg.ts",
			".tg.yaml",
			".tgi.json",
			".tgi.py",
			".tgi.ts",
		]
		.iter()
		.any(|suffix| name.ends_with(suffix))
}

#[must_use]
pub fn is_root_module_path(path: &Path) -> bool {
	let Some(name) = path.file_name() else {
		return false;
	};
	let Some(name) = name.to_str() else {
		return false;
	};
	tg::module::ROOT_MODULE_FILE_NAMES.contains(&name)
}

#[must_use]
pub fn is_non_root_module_path(path: &Path) -> bool {
	let Some(name) = path.file_name() else {
		return false;
	};
	let Some(name) = name.to_str() else {
		return false;
	};
	!tg::module::ROOT_MODULE_FILE_NAMES.contains(&name)
		&& (name.ends_with(".tg.js") || name.ends_with(".tg.py") || name.ends_with(".tg.ts"))
}

/// Get the kind of the module that a file's name declares it to be.
#[must_use]
pub fn try_module_kind_for_name(path: &Path) -> Option<tg::module::Kind> {
	let name = path.file_name()?.to_str()?;
	if name == "tangram.js" || name.ends_with(".tg.js") {
		return Some(tg::module::Kind::JavaScript);
	}
	if name == "tangram.ts" || name.ends_with(".tg.ts") {
		return Some(tg::module::Kind::TypeScript);
	}
	if name == "tangram.py" || name.ends_with(".tg.py") {
		return Some(tg::module::Kind::Python);
	}
	if let Some(format) = tg::module::config::Format::for_path(path) {
		return Some(format.kind());
	}
	if let Some(language) = tg::interface::Language::for_path(path) {
		return Some(language.kind());
	}
	None
}

/// Get the kind of the module that a file is, which its name declares, or else its module xattr.
pub fn try_module_kind_for_file(path: &Path) -> tg::Result<Option<tg::module::Kind>> {
	if let Some(kind) = try_module_kind_for_name(path) {
		return Ok(Some(kind));
	}
	tg::file::xattrs::read_module(path)
}

/// Get the path of the lockfile of a module, which is its sibling with the `lock` extension. A module with the `lock` extension in any case has none, because that path is the module itself on a case-insensitive file system.
#[must_use]
pub fn lockfile_path_for_module(path: &Path) -> Option<PathBuf> {
	if path
		.extension()
		.is_some_and(|extension| extension.eq_ignore_ascii_case("lock"))
	{
		return None;
	}
	Some(path.with_extension("lock"))
}

/// Get the path of the lockfile of a file, which only a module has. The lock of any other file is only in its lockattr.
pub fn try_lockfile_path_for_file(path: &Path) -> tg::Result<Option<PathBuf>> {
	if try_module_kind_for_file(path)?.is_none() {
		return Ok(None);
	}
	Ok(lockfile_path_for_module(path))
}

pub async fn try_get_root_module_file_name(
	package: tg::Either<&tg::Directory, &Path>,
) -> tg::Result<Option<&'static str>> {
	let instance = tg::instance()?;
	try_get_root_module_file_name_with_instance(instance, package).await
}

pub async fn try_get_root_module_file_name_with_instance<I>(
	instance: &I,
	package: tg::Either<&tg::Directory, &Path>,
) -> tg::Result<Option<&'static str>>
where
	I: tg::Instance,
{
	let mut name = None;
	for name_ in tg::module::ROOT_MODULE_FILE_NAMES {
		let exists = match package {
			tg::Either::Left(directory) => directory
				.try_get_entry_with_instance(instance, name_)
				.await
				.map_err(|error| tg::error!(!error, "failed to get the entry"))?
				.is_some(),
			tg::Either::Right(path) => tokio::fs::try_exists(path.join(*name_)).await.map_err(
				|error| tg::error!(!error, path = %path.display(), "failed to get the metadata"),
			)?,
		};
		if exists {
			if name.is_some() {
				return Err(tg::error!("package contains multiple root modules"));
			}
			name = Some(*name_);
		}
	}
	Ok(name)
}

pub fn try_get_root_module_file_name_sync(path: &Path) -> tg::Result<Option<&'static str>> {
	let mut name = None;
	for name_ in tg::module::ROOT_MODULE_FILE_NAMES {
		let exists = path.join(name_).try_exists().map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to get the metadata"),
		)?;
		if exists {
			if name.is_some() {
				return Err(tg::error!("found multiple root modules"));
			}
			name = Some(*name_);
		}
	}
	Ok(name)
}

impl Kind {
	/// Determine whether the kind is a kind of config module.
	#[must_use]
	pub fn is_config(self) -> bool {
		matches!(self, Self::Json | Self::Toml | Self::Yaml)
	}

	/// Determine whether the kind is a kind of interface module.
	#[must_use]
	pub fn is_interface(self) -> bool {
		matches!(
			self,
			Self::InterfaceJson | Self::InterfacePython | Self::InterfaceTypeScript
		)
	}
}

impl std::str::FromStr for Kind {
	type Err = tg::Error;
	fn from_str(value: &str) -> tg::Result<Self> {
		let kind = match value {
			"artifact" => Self::Artifact,
			"blob" => Self::Blob,
			"command" => Self::Command,
			"directory" => Self::Directory,
			"error" => Self::Error,
			"file" => Self::File,
			"graph" => Self::Graph,
			"interface_json" => Self::InterfaceJson,
			"interface_python" => Self::InterfacePython,
			"interface_typescript" => Self::InterfaceTypeScript,
			"javascript" => Self::JavaScript,
			"json" => Self::Json,
			"object" => Self::Object,
			"python" => Self::Python,
			"symlink" => Self::Symlink,
			"toml" => Self::Toml,
			"typescript" => Self::TypeScript,
			"typescript_declaration" => Self::TypeScriptDeclaration,
			"yaml" => Self::Yaml,
			_ => return Err(tg::error!("invalid module kind")),
		};
		Ok(kind)
	}
}
