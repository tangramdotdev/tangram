use {
	std::{
		collections::{BTreeMap, btree_map::Entry},
		ffi::OsString,
		path::{Path, PathBuf},
	},
	tangram_client::prelude::*,
};

#[cfg(target_os = "macos")]
mod darwin;
#[cfg(target_os = "linux")]
mod linux;

#[cfg(target_os = "macos")]
use self::darwin as platform;
#[cfg(target_os = "linux")]
use self::linux as platform;

#[derive(Clone, Debug)]
pub(crate) struct Library {
	pub name: OsString,
	pub source: PathBuf,
}

pub(crate) fn resolve() -> tg::Result<Vec<Library>> {
	let sources = platform::resolve()?;
	resolve_sources(sources)
}

pub(crate) fn stage(target_dir: &Path, libraries: &[Library]) -> tg::Result<()> {
	if libraries.is_empty() {
		return Ok(());
	}
	std::fs::create_dir_all(target_dir)
		.map_err(|error| tg::error!(!error, "failed to create the sandbox libraries directory"))?;
	for library in libraries {
		let target = target_dir.join(&library.name);
		copy_library(&library.source, &target).map_err(|error| {
			tg::error!(
				!error,
				source = %library.source.display(),
				target = %target.display(),
				"failed to stage the dynamic library"
			)
		})?;
	}
	Ok(())
}

fn resolve_sources(sources: Vec<PathBuf>) -> tg::Result<Vec<Library>> {
	let mut libraries = BTreeMap::<OsString, PathBuf>::new();
	for source in sources {
		let name = source.file_name().ok_or_else(|| {
			tg::error!(
				path = %source.display(),
				"failed to get the dynamic library file name"
			)
		})?;

		// Resolve aliases only for duplicate names because stat and open already follow the source symlinks.
		match libraries.entry(name.to_owned()) {
			Entry::Occupied(entry)
				if entry.get() != &source
					&& canonicalize(entry.get())? != canonicalize(&source)? =>
			{
				return Err(tg::error!(
					name = %Path::new(name).display(),
					path_a = %entry.get().display(),
					path_b = %source.display(),
					"found conflicting dynamic libraries"
				));
			},
			Entry::Occupied(_) => (),
			Entry::Vacant(entry) => {
				entry.insert(source);
			},
		}
	}
	let libraries = libraries
		.into_iter()
		.map(|(name, source)| Library { name, source })
		.collect();
	Ok(libraries)
}

fn canonicalize(path: &Path) -> tg::Result<PathBuf> {
	std::fs::canonicalize(path).map_err(|error| {
		tg::error!(
			!error,
			path = %path.display(),
			"failed to resolve the dynamic library path"
		)
	})
}

fn copy_library(source: &Path, target: &Path) -> std::io::Result<()> {
	// Keep the libraries bundled with the root filesystem.
	if target.try_exists()? {
		return Ok(());
	}
	std::fs::copy(source, target)?;
	#[cfg(target_os = "linux")]
	{
		let permissions =
			<std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o755);
		std::fs::set_permissions(target, permissions)?;
	}

	Ok(())
}

#[cfg(test)]
mod tests {
	use {
		super::{resolve_sources, stage},
		std::{
			fs::{self, Permissions},
			os::unix::fs::{MetadataExt as _, PermissionsExt as _, symlink},
		},
		tangram_util::fs::Temp,
	};

	#[test]
	fn resolve_duplicate_library_names() {
		let temp = Temp::new().unwrap();
		let first = temp.path().join("a/libexample.so");
		let second = temp.path().join("b/libexample.so");
		fs::create_dir_all(first.parent().unwrap()).unwrap();
		fs::create_dir_all(second.parent().unwrap()).unwrap();
		fs::write(&first, b"first").unwrap();
		symlink(&first, &second).unwrap();
		let sources = vec![first, second.clone()];
		assert_eq!(resolve_sources(sources.clone()).unwrap().len(), 1);
		fs::remove_file(&second).unwrap();
		fs::write(second, b"second").unwrap();
		assert!(resolve_sources(sources).is_err());
	}

	#[test]
	fn staging_isolates_host_libraries() {
		let temp = Temp::new().unwrap();
		fs::create_dir(temp.path()).unwrap();
		let source = temp.path().join("libexample.so");
		fs::write(&source, b"library").unwrap();
		fs::set_permissions(&source, Permissions::from_mode(0o444)).unwrap();
		let libraries = resolve_sources(vec![source.clone()]).unwrap();
		let directory = temp.path().join("lib");
		stage(&directory, &libraries).unwrap();
		let host = fs::metadata(source).unwrap();
		let staged = fs::metadata(directory.join("libexample.so")).unwrap();
		assert_ne!(staged.ino(), host.ino());
		assert_eq!(host.mode() & 0o777, 0o444);
	}
}
