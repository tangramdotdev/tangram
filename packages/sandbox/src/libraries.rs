use {
	std::{
		collections::{BTreeMap, btree_map::Entry},
		ffi::OsString,
		os::unix::fs::MetadataExt as _,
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
	#[cfg(target_os = "macos")]
	let mut source = std::fs::File::open(source)?;

	// Let macOS create the destination as a copy-on-write clone with its own inode.
	#[cfg(target_os = "macos")]
	{
		use rustix::fs::{CWD, CloneFlags, fclonefileat};
		if fclonefileat(&source, CWD, target, CloneFlags::NOOWNERCOPY).is_ok() {
			return Ok(());
		}
	}

	// Keep the libraries bundled with the root filesystem, but never write through an existing link.
	let mut target = match std::fs::File::create_new(target) {
		Ok(file) => file,
		Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
			let metadata = std::fs::symlink_metadata(target)?;
			if metadata.is_file() && metadata.nlink() == 1 {
				return Ok(());
			}
			return Err(error);
		},
		Err(error) => return Err(error),
	};

	// Share only the data blocks on Linux so that the sandbox keeps its own permissions and SELinux label.
	#[cfg(target_os = "linux")]
	{
		let mut source = std::fs::File::open(source)?;
		if rustix::fs::ioctl_ficlone(&target, &source).is_err() {
			std::io::copy(&mut source, &mut target)?;
		}
		let permissions =
			<std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o755);
		target.set_permissions(permissions)?;
	}
	#[cfg(target_os = "macos")]
	{
		std::io::copy(&mut source, &mut target)?;
		target.set_permissions(source.metadata()?.permissions())?;
	}

	Ok(())
}

#[cfg(test)]
mod tests {
	use {
		super::{Library, resolve_sources, stage},
		rustix::fs::{XattrFlags, getxattr, setxattr},
		std::{
			fs::{self, Permissions},
			os::unix::fs::{FileExt as _, MetadataExt as _, PermissionsExt as _, symlink},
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
	fn staging_isolates_host_library_data_and_metadata() {
		// Resolve a versioned library through its soname on the same filesystem as the sandbox.
		let temp = Temp::new().unwrap();
		fs::create_dir(temp.path()).unwrap();
		let source = temp.path().join("libexample.so.1.0");
		let link = temp.path().join("libexample.so.1");
		let contents = vec![0x42; 16 * 1024];
		fs::write(&source, &contents).unwrap();
		symlink(&source, &link).unwrap();
		let attribute = "user.example";
		setxattr(&source, attribute, b"host", XattrFlags::empty()).unwrap();
		fs::set_permissions(&source, Permissions::from_mode(0o444)).unwrap();
		let libraries = resolve_sources(vec![link]).unwrap();

		// Check the staged contents and permissions before changing the sandbox metadata.
		let directory = temp.path().join("lib");
		let target = directory.join("libexample.so.1");
		stage(&directory, &libraries).unwrap();
		assert_eq!(fs::read(&target).unwrap(), contents);
		let host = fs::metadata(&source).unwrap();
		let staged = fs::symlink_metadata(&target).unwrap();
		assert!(staged.is_file());
		assert_eq!(staged.dev(), host.dev());
		assert_ne!(staged.ino(), host.ino());
		assert_eq!(host.mode() & 0o777, 0o444);
		#[cfg(target_os = "linux")]
		assert_eq!(staged.mode() & 0o777, 0o755);
		#[cfg(target_os = "macos")]
		assert_eq!(staged.mode() & 0o777, 0o444);

		// Simulate a relabel with an unprivileged extended attribute.
		fs::set_permissions(&target, Permissions::from_mode(0o600)).unwrap();
		setxattr(&target, attribute, b"sandbox", XattrFlags::empty()).unwrap();
		assert_eq!(fs::metadata(&source).unwrap().mode() & 0o777, 0o444);
		let mut value = [0; 4];
		getxattr(&source, attribute, &mut value[..]).unwrap();
		assert_eq!(&value, b"host");

		// Overwrite part of a staged block and check that the host data is unchanged.
		let file = fs::File::options().write(true).open(&target).unwrap();
		file.write_all_at(b"sandbox", 4096).unwrap();
		assert_eq!(fs::read(&source).unwrap(), contents);
	}

	#[test]
	fn staging_preserves_bundled_files_and_rejects_links() {
		let temp = Temp::new().unwrap();
		fs::create_dir(temp.path()).unwrap();
		let source = temp.path().join("host");
		let target = temp.path().join("libexample.so");
		fs::write(&source, b"host").unwrap();
		fs::write(&target, b"bundled").unwrap();
		let library = Library {
			name: target.file_name().unwrap().to_owned(),
			source: source.clone(),
		};
		let libraries = [library];
		stage(temp.path(), &libraries).unwrap();
		assert_eq!(fs::read(&target).unwrap(), b"bundled");
		fs::remove_file(&target).unwrap();
		fs::hard_link(&source, &target).unwrap();
		assert!(stage(temp.path(), &libraries).is_err());
		fs::remove_file(&target).unwrap();
		symlink(&source, &target).unwrap();
		assert!(stage(temp.path(), &libraries).is_err());
		assert_eq!(fs::read(&source).unwrap(), b"host");
	}
}
