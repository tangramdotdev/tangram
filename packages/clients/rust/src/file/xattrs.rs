use {
	crate::prelude::*,
	std::{ffi::OsString, path::Path},
};

mod dependencies;
mod shards;
#[cfg(test)]
mod tests;

pub use self::dependencies::{Entry, encode_dependencies, is_dependencies_name};

pub const CHECKSUM_NAME: &str = "user.tangram.checksum";
pub const DEPENDENCIES_NAME: &str = "user.tangram.dependencies";
pub const ERROR_NAME: &str = "user.tangram.error";
pub const LOCK_NAME: &str = "user.tangram.lock";
/// The maximum extended attribute value size used by virtual filesystems.
pub const MAX_VALUE_SIZE: usize = 64 * 1024;
pub const MODULE_NAME: &str = "user.tangram.module";
pub const OUTCOME_NAME: &str = "user.tangram.outcome";
pub const OUTPUT_NAME: &str = "user.tangram.output";
pub const TOKEN_NAME: &str = "user.tangram.token";

#[derive(Clone, Copy, Debug)]
pub struct Arg<'a> {
	/// `None` removes the attributes; `Some(&[])` writes an empty list.
	pub dependencies: Option<&'a [tg::Reference]>,

	/// Only the listed attributes are modified; `None` removes an attribute.
	pub required: &'a [Required<'a>],

	pub token: Option<&'a tg::authorization::Token>,
}

#[derive(Clone, Copy, Debug)]
pub struct Options {
	/// The initial maximum dependency shard size, in bytes.
	pub max_value_size: usize,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Output {
	pub dependencies: Option<Vec<tg::Reference>>,
	pub token: Option<tg::authorization::Token>,
}

#[derive(Clone, Copy, Debug)]
pub enum Required<'a> {
	Lock(Option<&'a [u8]>),
	Module(Option<&'a [u8]>),
}

/// An object whose extended attributes are read and written.
pub trait Object {
	fn get(&self, name: &str) -> std::io::Result<Option<Vec<u8>>>;

	fn list(&self) -> std::io::Result<Vec<OsString>>;

	fn remove(&self, name: &str) -> std::io::Result<()>;

	fn set(&self, name: &str, value: &[u8]) -> std::io::Result<()>;
}

// A path whose final symlink is followed.
struct Deref<'a>(&'a Path);

// A path whose final symlink is not followed.
struct Link<'a>(&'a Path);

/// Read checkout metadata, following symlinks and reporting filesystem errors.
pub fn read(path: impl AsRef<Path>) -> tg::Result<Output> {
	// List the attributes.
	let path = path.as_ref();
	let names = xattr::list_deref(path)
		.map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to list the checkout xattrs"),
		)?
		.collect::<Vec<_>>();
	let has_token = names
		.iter()
		.any(|name| name == tg::file::xattrs::TOKEN_NAME);

	// Read the dependencies.
	let dependencies =
		dependencies::try_read_dependencies_xattrs(names, |name| xattr::get_deref(path, name))?;

	// Read the token.
	let token = if has_token {
		let value = xattr::get_deref(path, tg::file::xattrs::TOKEN_NAME)
			.map_err(|error| tg::error!(!error, "failed to read the file token xattr"))?
			.ok_or_else(|| tg::error!("the file token xattr disappeared"))?;
		Some(deserialize_token_xattr(&value)?)
	} else {
		None
	};

	// Create the output.
	let output = Output {
		dependencies,
		token,
	};

	Ok(output)
}

/// Write checkout metadata through symlinks, reserving space for required attributes before tokens.
/// The write may omit tokens to fit the xattr limits and may leave partial metadata on error.
pub fn write(path: impl AsRef<Path>, arg: Arg<'_>, options: Options) -> tg::Result<()> {
	write_with_object(&Deref(path.as_ref()), arg, options)
}

/// Write checkout metadata to an xattr object, reserving space for required attributes before tokens.
pub fn write_with_object(object: &impl Object, arg: Arg<'_>, options: Options) -> tg::Result<()> {
	// Validate the arg.
	if options.max_value_size == 0 {
		return Err(tg::error!(
			"the maximum xattr value size must be greater than zero"
		));
	}
	let Arg {
		dependencies,
		required,
		token,
	} = arg;

	// Remove existing optional and required xattrs that are already present on the object.
	let existing = object
		.list()
		.map_err(|error| tg::error!(!error, "failed to list the file's xattrs"))?;
	if !existing.is_empty() {
		for name in &existing {
			let Some(name) = name.to_str() else {
				continue;
			};
			if tg::file::xattrs::is_dependencies_name(name) || name == tg::file::xattrs::TOKEN_NAME
			{
				remove_xattr(object, name)?;
			}
		}
		for attribute in required {
			let (name, _) = attribute.parts();
			if existing.iter().any(|existing| existing == name) {
				remove_xattr(object, name)?;
			}
		}
	}

	// Write the required xattrs first to reserve space for them.
	for attribute in required {
		let (name, value) = attribute.parts();
		if let Some(value) = value {
			object.set(name, value).map_err(
				|error| tg::error!(!error, %name, "failed to write a required file xattr"),
			)?;
		}
	}

	// Write the file token.
	let token_written = if let Some(token) = token {
		let value = token.to_string();
		match object.set(tg::file::xattrs::TOKEN_NAME, value.as_bytes()) {
			Ok(()) => true,
			Err(error) if is_capacity_error(&error) => false,
			Err(error) => {
				return Err(tg::error!(!error, "failed to write the file token xattr"));
			},
		}
	} else {
		false
	};

	// Write the dependencies.
	let Some(dependencies) = dependencies else {
		return Ok(());
	};
	if (token.is_none() || token_written)
		&& write_dependencies_xattrs(object, dependencies, options.max_value_size)?
	{
		return Ok(());
	}

	// Omit the dependency tokens.
	let dependencies = dependencies
		.iter()
		.cloned()
		.map(tg::Reference::without_tokens)
		.collect::<Vec<_>>();
	if (token.is_none() || token_written)
		&& write_dependencies_xattrs(object, &dependencies, options.max_value_size)?
	{
		return Ok(());
	}

	// Omit the file token.
	remove_xattr(object, tg::file::xattrs::TOKEN_NAME)?;
	if !write_dependencies_xattrs(object, &dependencies, options.max_value_size)? {
		return Err(tg::error!(
			"the dependencies do not fit in the available xattr space"
		));
	}

	Ok(())
}

/// Encode the xattrs for a newly created file when no pre-existing xattrs need to be removed.
pub fn encode_new(arg: Arg<'_>, options: Options) -> tg::Result<Vec<(String, Vec<u8>)>> {
	if options.max_value_size == 0 {
		return Err(tg::error!(
			"the maximum xattr value size must be greater than zero"
		));
	}
	let mut entries = Vec::new();
	for attribute in arg.required {
		let (name, value) = attribute.parts();
		if let Some(value) = value {
			entries.push((name.to_owned(), value.to_vec()));
		}
	}
	if let Some(token) = arg.token {
		entries.push((TOKEN_NAME.to_owned(), token.to_string().into_bytes()));
	}
	if let Some(dependencies) = arg.dependencies {
		for entry in encode_dependencies(dependencies, options.max_value_size)? {
			entries.push((entry.name, entry.value.to_vec()));
		}
	}
	Ok(entries)
}

/// Determine whether an I/O error from setting an xattr is a capacity or value-size error.
#[must_use]
pub fn is_capacity_error(error: &std::io::Error) -> bool {
	matches!(
		error.raw_os_error(),
		Some(libc::E2BIG | libc::EDQUOT | libc::ENOSPC | libc::ERANGE)
	)
}

pub fn read_checksum(path: impl AsRef<Path>) -> tg::Result<Option<Vec<u8>>> {
	let value = xattr::get(path, CHECKSUM_NAME)
		.map_err(|error| tg::error!(!error, "failed to read the checksum xattr"))?;
	Ok(value)
}

pub fn write_checksum(path: impl AsRef<Path>, value: &[u8]) -> tg::Result<()> {
	xattr::set(path, CHECKSUM_NAME, value)
		.map_err(|error| tg::error!(!error, "failed to write the checksum xattr"))?;
	Ok(())
}

/// Read a serialized error, using the file contents when the attribute is empty.
pub fn read_error(path: impl AsRef<Path>) -> tg::Result<Option<Vec<u8>>> {
	let value = read_process_attribute(path.as_ref(), ERROR_NAME)
		.map_err(|error| tg::error!(!error, "failed to read the error xattr"))?;
	Ok(value)
}

pub fn write_error(path: impl AsRef<Path>, value: &[u8]) -> tg::Result<()> {
	shards::write_sharded(path, ERROR_NAME, value)
		.map_err(|error| tg::error!(!error, "failed to write the error xattr"))?;
	Ok(())
}

pub fn read_lock(path: impl AsRef<Path>) -> tg::Result<Option<Vec<u8>>> {
	read_lock_with_object(&Link(path.as_ref()))
}

pub fn read_lock_with_object(object: &impl Object) -> tg::Result<Option<Vec<u8>>> {
	let value = object
		.get(LOCK_NAME)
		.map_err(|error| tg::error!(!error, "failed to read the lock xattr"))?;
	Ok(value)
}

pub fn write_lock(path: impl AsRef<Path>, value: &[u8]) -> tg::Result<()> {
	write_lock_with_object(&Link(path.as_ref()), value)
}

pub fn write_lock_with_object(object: &impl Object, value: &[u8]) -> tg::Result<()> {
	object
		.set(LOCK_NAME, value)
		.map_err(|error| tg::error!(!error, "failed to write the lock xattr"))?;
	Ok(())
}

/// Read a serialized outcome, using the file contents when the attribute is empty.
pub fn read_outcome(path: impl AsRef<Path>) -> tg::Result<Option<Vec<u8>>> {
	let value = read_process_attribute(path.as_ref(), OUTCOME_NAME)
		.map_err(|error| tg::error!(!error, "failed to read the outcome xattr"))?;
	Ok(value)
}

pub fn write_outcome(path: impl AsRef<Path>, value: &[u8]) -> tg::Result<()> {
	shards::write_sharded(path, OUTCOME_NAME, value)
		.map_err(|error| tg::error!(!error, "failed to write the outcome xattr"))?;
	Ok(())
}

/// Read a serialized output, using the file contents when the attribute is empty.
pub fn read_output(path: impl AsRef<Path>) -> tg::Result<Option<Vec<u8>>> {
	let value = read_process_attribute(path.as_ref(), OUTPUT_NAME)
		.map_err(|error| tg::error!(!error, "failed to read the output xattr"))?;
	Ok(value)
}

pub fn write_output(path: impl AsRef<Path>, value: &[u8]) -> tg::Result<()> {
	shards::write_sharded(path, OUTPUT_NAME, value)
		.map_err(|error| tg::error!(!error, "failed to write the output xattr"))?;
	Ok(())
}

/// Read dependencies through symlinks, reporting filesystem errors.
pub fn read_dependencies(path: impl AsRef<Path>) -> tg::Result<Option<Vec<tg::Reference>>> {
	let path = path.as_ref();
	let names = xattr::list_deref(path)
		.map_err(|error| tg::error!(!error, "failed to list the file's xattrs"))?;
	dependencies::try_read_dependencies_xattrs(names, |name| xattr::get_deref(path, name))
}

/// Read checkin metadata without following symlinks, treating an inaccessible attribute list as absent.
pub fn read_dependencies_for_checkin(
	path: impl AsRef<Path>,
) -> tg::Result<Option<Vec<tg::Reference>>> {
	read_dependencies_for_checkin_with_object(&Link(path.as_ref()))
}

/// Read checkin metadata from an xattr object, treating an inaccessible attribute list as absent.
pub fn read_dependencies_for_checkin_with_object(
	object: &impl Object,
) -> tg::Result<Option<Vec<tg::Reference>>> {
	let Ok(names) = object.list() else {
		return Ok(None);
	};
	dependencies::try_read_dependencies_xattrs(names, |name| object.get(name))
}

/// Replace dependencies through symlinks, omitting their tokens only if required to fit the filesystem.
pub fn write_dependencies(
	path: impl AsRef<Path>,
	references: &[tg::Reference],
	options: Options,
) -> tg::Result<()> {
	let object = Deref(path.as_ref());
	if options.max_value_size == 0 {
		return Err(tg::error!(
			"the maximum xattr value size must be greater than zero"
		));
	}
	remove_dependencies_xattrs(&object)?;
	if write_dependencies_xattrs(&object, references, options.max_value_size)? {
		return Ok(());
	}
	let references = references
		.iter()
		.cloned()
		.map(tg::Reference::without_tokens)
		.collect::<Vec<_>>();
	if !write_dependencies_xattrs(&object, &references, options.max_value_size)? {
		return Err(tg::error!(
			"the dependencies do not fit in the available xattr space"
		));
	}
	Ok(())
}

pub fn read_module(path: impl AsRef<Path>) -> tg::Result<Option<tg::module::Kind>> {
	read_module_with_object(&Link(path.as_ref()))
}

pub fn read_module_with_object(object: &impl Object) -> tg::Result<Option<tg::module::Kind>> {
	let Some(value) = object
		.get(MODULE_NAME)
		.map_err(|error| tg::error!(!error, "failed to read the module xattr"))?
	else {
		return Ok(None);
	};
	let value = std::str::from_utf8(&value)
		.map_err(|error| tg::error!(!error, "the module xattr is not valid utf-8"))?;
	let kind = value
		.parse()
		.map_err(|error| tg::error!(!error, "failed to parse the module kind"))?;
	Ok(Some(kind))
}

pub fn write_module(path: impl AsRef<Path>, kind: tg::module::Kind) -> tg::Result<()> {
	xattr::set(path, MODULE_NAME, kind.to_string().as_bytes())
		.map_err(|error| tg::error!(!error, "failed to write the module xattr"))?;
	Ok(())
}

/// Read an optional checkin token, treating an inaccessible attribute as absent.
pub fn read_token(path: impl AsRef<Path>) -> tg::Result<Option<tg::authorization::Token>> {
	read_token_with_object(&Link(path.as_ref()))
}

/// Read an optional checkin token from an xattr object, treating an inaccessible attribute as absent.
pub fn read_token_with_object(
	object: &impl Object,
) -> tg::Result<Option<tg::authorization::Token>> {
	let Ok(Some(value)) = object.get(TOKEN_NAME) else {
		return Ok(None);
	};
	let token = deserialize_token_xattr(&value)?;
	Ok(Some(token))
}

pub fn write_token(path: impl AsRef<Path>, token: &tg::authorization::Token) -> tg::Result<()> {
	write_token_with_object(&Link(path.as_ref()), token)
}

pub fn write_token_with_object(
	object: &impl Object,
	token: &tg::authorization::Token,
) -> tg::Result<()> {
	object
		.set(TOKEN_NAME, token.to_string().as_bytes())
		.map_err(|error| tg::error!(!error, "failed to write the file token xattr"))?;
	Ok(())
}

pub fn remove_lock(path: impl AsRef<Path>) -> tg::Result<()> {
	remove_lock_with_object(&Link(path.as_ref()))
}

pub fn remove_lock_with_object(object: &impl Object) -> tg::Result<()> {
	match object.remove(LOCK_NAME) {
		Ok(()) => {},
		Err(error) if is_missing_xattr_error(&error) => {},
		Err(error) => return Err(tg::error!(!error, "failed to remove the lock xattr")),
	}
	Ok(())
}

impl<'a> Required<'a> {
	fn parts(&self) -> (&'static str, Option<&'a [u8]>) {
		match self {
			Self::Lock(value) => (LOCK_NAME, *value),
			Self::Module(value) => (MODULE_NAME, *value),
		}
	}
}

impl Default for Options {
	fn default() -> Self {
		Self {
			max_value_size: tg::file::xattrs::MAX_VALUE_SIZE,
		}
	}
}

impl Object for Deref<'_> {
	fn get(&self, name: &str) -> std::io::Result<Option<Vec<u8>>> {
		xattr::get_deref(self.0, name)
	}

	fn list(&self) -> std::io::Result<Vec<OsString>> {
		let names = xattr::list_deref(self.0)?.collect();
		Ok(names)
	}

	fn remove(&self, name: &str) -> std::io::Result<()> {
		xattr::remove_deref(self.0, name)
	}

	fn set(&self, name: &str, value: &[u8]) -> std::io::Result<()> {
		xattr::set_deref(self.0, name, value)
	}
}

impl Object for Link<'_> {
	fn get(&self, name: &str) -> std::io::Result<Option<Vec<u8>>> {
		xattr::get(self.0, name)
	}

	fn list(&self) -> std::io::Result<Vec<OsString>> {
		let names = xattr::list(self.0)?.collect();
		Ok(names)
	}

	fn remove(&self, name: &str) -> std::io::Result<()> {
		xattr::remove(self.0, name)
	}

	fn set(&self, name: &str, value: &[u8]) -> std::io::Result<()> {
		xattr::set(self.0, name, value)
	}
}

fn read_process_attribute(path: &Path, name: &str) -> std::io::Result<Option<Vec<u8>>> {
	let value = shards::read_sharded(path, name)?;
	if value.as_ref().is_some_and(Vec::is_empty) {
		return std::fs::read(path).map(Some);
	}
	Ok(value)
}

fn deserialize_token_xattr(value: &[u8]) -> tg::Result<tg::authorization::Token> {
	let value = std::str::from_utf8(value)
		.map_err(|error| tg::error!(!error, "the file token xattr is not valid utf-8"))?;
	let token = value
		.parse()
		.map_err(|error| tg::error!(!error, "failed to parse the file token xattr"))?;
	Ok(token)
}

fn write_dependencies_xattrs(
	object: &impl Object,
	references: &[tg::Reference],
	mut max_value_size: usize,
) -> tg::Result<bool> {
	loop {
		// Write the dependency shards.
		let xattrs = tg::file::xattrs::encode_dependencies(references, max_value_size)?;
		let mut error = None;
		for xattr in xattrs {
			if let Err(inner) = object.set(&xattr.name, &xattr.value) {
				error.replace(inner);
				break;
			}
		}
		let Some(error) = error else {
			return Ok(true);
		};

		// Remove the partial xattrs before retrying.
		remove_dependencies_xattrs(object)?;
		if is_value_size_error(&error) && max_value_size > 1 {
			max_value_size /= 2;
			continue;
		}
		if is_capacity_error(&error) {
			return Ok(false);
		}

		return Err(tg::error!(!error, "failed to write a dependencies xattr"));
	}
}

fn remove_dependencies_xattrs(object: &impl Object) -> tg::Result<()> {
	let names = object
		.list()
		.map_err(|error| tg::error!(!error, "failed to list the file's xattrs"))?;
	for name in names {
		let Some(name) = name.to_str() else {
			continue;
		};
		if !tg::file::xattrs::is_dependencies_name(name) {
			continue;
		}
		remove_xattr(object, name)?;
	}

	Ok(())
}

fn remove_xattr(object: &impl Object, name: &str) -> tg::Result<()> {
	match object.remove(name) {
		Ok(()) => {},
		Err(error) if is_missing_xattr_error(&error) => {},
		Err(error) => return Err(tg::error!(!error, %name, "failed to remove a file xattr")),
	}
	Ok(())
}

fn is_value_size_error(error: &std::io::Error) -> bool {
	matches!(error.raw_os_error(), Some(libc::E2BIG | libc::ERANGE))
}

fn is_missing_xattr_error(error: &std::io::Error) -> bool {
	if error.kind() == std::io::ErrorKind::NotFound {
		return true;
	}
	#[cfg(target_os = "linux")]
	if error.raw_os_error() == Some(libc::ENODATA) {
		return true;
	}
	#[cfg(target_os = "macos")]
	if error.raw_os_error() == Some(libc::ENOATTR) {
		return true;
	}
	false
}
