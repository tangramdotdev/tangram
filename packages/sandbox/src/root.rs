use {
	crate::libraries,
	std::{
		os::unix::fs::MetadataExt as _,
		path::{Path, PathBuf},
		time::SystemTime,
	},
	tangram_client::prelude::*,
};

const LIBRARY_PATH: &str = "opt/tangram/lib";
const ROOTFS: include_dir::Dir<'static> = include_dir::include_dir!("$OUT_DIR/rootfs");

#[derive(Clone, Debug)]
pub struct Arg {
	pub build_attempts: usize,
	pub path: PathBuf,
	pub tangram_image_path: PathBuf,
	pub vm: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct InputTimes {
	libraries: Vec<SystemTime>,
	tangram: SystemTime,
}

pub fn create(arg: &Arg) -> tg::Result<()> {
	// Resolve the build inputs.
	let libraries = libraries::resolve()?;
	let mut current_input_times = input_times(&arg.tangram_image_path, &libraries)?;
	let temp_path = temporary_path(&arg.path)?;
	if root_is_current(&arg.path, current_input_times.latest(), arg.vm)? {
		remove_path(&temp_path)?;
		return Ok(());
	}

	// Prepare a temporary sibling so that installation stays on one filesystem.
	let parent_path = arg.path.parent().ok_or_else(|| {
		tg::error!(
			path = %arg.path.display(),
			"failed to get the sandbox directory parent"
		)
	})?;
	std::fs::create_dir_all(parent_path).map_err(|error| {
		tg::error!(
			!error,
			path = %parent_path.display(),
			"failed to create the sandbox directory parent"
		)
	})?;

	for _ in 0..arg.build_attempts {
		// Build the root without modifying the installed root.
		remove_path(&temp_path)?;
		let result = build(&temp_path, &arg.tangram_image_path, &libraries, arg.vm);
		if let Err(error) = result {
			remove_path(&temp_path).ok();
			return Err(error);
		}

		// Retry if an input changed while the root was being built.
		let next_input_times = match input_times(&arg.tangram_image_path, &libraries) {
			Ok(input_times) => input_times,
			Err(error) => {
				remove_path(&temp_path).ok();
				return Err(error);
			},
		};
		if current_input_times != next_input_times {
			current_input_times = next_input_times;
			continue;
		}

		// Install the complete root atomically.
		let result = install(&temp_path, &arg.path, parent_path);
		if result.is_err() {
			remove_path(&temp_path).ok();
		}
		return result;
	}
	remove_path(&temp_path).ok();
	let error = tg::error!(
		attempts = %arg.build_attempts,
		"the sandbox inputs did not stabilize while building the root"
	);

	Err(error)
}

impl InputTimes {
	#[must_use]
	fn latest(&self) -> SystemTime {
		self.libraries
			.iter()
			.copied()
			.fold(self.tangram, std::cmp::max)
	}
}

fn build(
	path: &Path,
	tangram_path: &Path,
	libraries: &[libraries::Library],
	vm: bool,
) -> tg::Result<()> {
	// Extract and prepare the root filesystem.
	std::fs::create_dir(path).map_err(|error| {
		tg::error!(
			!error,
			path = %path.display(),
			"failed to create the sandbox directory"
		)
	})?;
	let permissions = <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o755);
	ROOTFS.extract(path).map_err(
		|error| tg::error!(!error, path = %path.display(), "failed to extract the sandbox rootfs"),
	)?;
	set_rootfs_permissions(path, &ROOTFS, &permissions)?;
	restore_rootfs_symlinks(path)?;
	create_rootfs_mountpoints(path)?;

	// Create the guest-specific files.
	if vm {
		stage_tangram(path, tangram_path)?;
	}

	// Stage the shared libraries. When tangram links musl dynamically, stage them apart from the root filesystem's glibc libraries, and launch tangram with the musl loader, because the root filesystem's launcher uses the glibc loader.
	let lib_path = path.join(LIBRARY_PATH);
	if let Some(loader) = musl_loader(libraries) {
		libraries::stage(&lib_path.join("musl"), libraries)?;
		write_musl_launcher(path, loader)?;
	} else {
		libraries::stage(&lib_path, libraries)?;
	}

	// Sync the root filesystem and update its modification time.
	sync_root(path).map_err(|error| {
		tg::error!(
			!error,
			path = %path.display(),
			"failed to sync the sandbox directory"
		)
	})?;
	let modified = SystemTime::now();
	tangram_util::fs::set_modified_sync(path, modified).map_err(|error| {
		tg::error!(
			!error,
			path = %path.display(),
			"failed to set the sandbox directory modification time"
		)
	})?;

	Ok(())
}

fn sync_root(path: &Path) -> std::io::Result<()> {
	use tangram_util::fs::sync_recursive_sync;

	// Sync the libraries and executable under opt concurrently with the rest of the root.
	std::thread::scope(|scope| {
		let opt = path.join("opt");
		let worker =
			std::thread::Builder::new().spawn_scoped(scope, move || sync_recursive_sync(opt));
		let Ok(worker) = worker else {
			return sync_recursive_sync(path);
		};
		for entry in std::fs::read_dir(path)? {
			let entry = entry?;
			if entry.file_name() != "opt" {
				sync_recursive_sync(entry.path())?;
			}
		}
		worker.join().unwrap()?;

		// Sync the root after both sets of children are durable.
		std::fs::File::open(path)?.sync_all()?;

		Ok(())
	})
}

fn input_times(tangram_path: &Path, libraries: &[libraries::Library]) -> tg::Result<InputTimes> {
	// Read the executable modification time.
	let metadata = std::fs::metadata(tangram_path).map_err(|error| {
		tg::error!(
			!error,
			path = %tangram_path.display(),
			"failed to stat a sandbox input"
		)
	})?;
	let tangram = metadata.modified().map_err(|error| {
		tg::error!(
			!error,
			path = %tangram_path.display(),
			"failed to get a sandbox input modification time"
		)
	})?;

	// Read the library modification times.
	let mut library_times = Vec::with_capacity(libraries.len());
	for library in libraries {
		let metadata = std::fs::metadata(&library.source).map_err(|error| {
			tg::error!(
				!error,
				path = %library.source.display(),
				"failed to stat a sandbox input"
			)
		})?;
		let modified = metadata.modified().map_err(|error| {
			tg::error!(
				!error,
				path = %library.source.display(),
				"failed to get a sandbox input modification time"
			)
		})?;
		library_times.push(modified);
	}

	// Create the input times.
	let libraries = library_times;
	let input_times = InputTimes { libraries, tangram };

	Ok(input_times)
}

fn install(temp_path: &Path, path: &Path, parent_path: &Path) -> tg::Result<()> {
	// Install the prepared root filesystem.
	let exists = match std::fs::symlink_metadata(path) {
		Ok(_) => true,
		Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
		Err(error) => {
			return Err(tg::error!(
				!error,
				path = %path.display(),
				"failed to stat the sandbox directory"
			));
		},
	};
	if exists {
		tangram_util::fs::rename_exchange_sync(temp_path, path).map_err(|error| {
			tg::error!(
				!error,
				from = %temp_path.display(),
				to = %path.display(),
				"failed to install the sandbox directory"
			)
		})?;
	} else {
		tangram_util::fs::rename_noreplace_sync(temp_path, path).map_err(|error| {
			tg::error!(
				!error,
				from = %temp_path.display(),
				to = %path.display(),
				"failed to install the sandbox directory"
			)
		})?;
	}

	// Sync the parent directory.
	sync_file(parent_path)?;

	// Remove the old root because it may still contain hard links to host libraries.
	remove_path(temp_path)?;
	sync_file(parent_path)?;

	Ok(())
}

fn remove_path(path: &Path) -> tg::Result<()> {
	match tangram_util::fs::remove_sync(path) {
		Ok(()) => Ok(()),
		Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
		Err(error) => Err(tg::error!(
			!error,
			path = %path.display(),
			"failed to remove the sandbox directory"
		)),
	}
}

fn root_is_current(path: &Path, input_modified: SystemTime, vm: bool) -> tg::Result<bool> {
	// Check the root filesystem path.
	let metadata = match std::fs::symlink_metadata(path) {
		Ok(metadata) => metadata,
		Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
		Err(error) => {
			return Err(tg::error!(
				!error,
				path = %path.display(),
				"failed to stat the sandbox directory"
			));
		},
	};
	if !metadata.is_dir() {
		return Ok(false);
	}

	// Check the guest-specific files.
	if vm {
		let tangram_path = path.join("opt/tangram/libexec/tangram");
		let metadata = match std::fs::metadata(&tangram_path) {
			Ok(metadata) => metadata,
			Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
			Err(error) => {
				return Err(tg::error!(
					!error,
					path = %tangram_path.display(),
					"failed to stat the staged tangram executable"
				));
			},
		};
		if !metadata.is_file() || metadata.len() == 0 {
			return Ok(false);
		}
	}

	// Compare the root filesystem and input modification times.
	let modified = metadata.modified().map_err(|error| {
		tg::error!(
			!error,
			path = %path.display(),
			"failed to get the sandbox directory modification time"
		)
	})?;
	if modified <= input_modified {
		return Ok(false);
	}

	// Check the entire library tree, including musl and libraries that the executable no longer loads.
	let path = path.join(LIBRARY_PATH);
	let current = match libraries_are_private(&path) {
		Ok(private) => private,
		Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
		Err(error) => {
			return Err(tg::error!(
				!error,
				path = %path.display(),
				"failed to inspect the sandbox libraries"
			));
		},
	};

	Ok(current)
}

fn libraries_are_private(path: &Path) -> std::io::Result<bool> {
	if !std::fs::symlink_metadata(path)?.is_dir() {
		return Ok(false);
	}
	for entry in std::fs::read_dir(path)? {
		let entry = entry?;
		let metadata = entry.metadata()?;
		if metadata.is_dir() {
			if !libraries_are_private(&entry.path())? {
				return Ok(false);
			}
		} else if !metadata.is_file() || metadata.nlink() != 1 {
			return Ok(false);
		}
	}
	Ok(true)
}

fn sync_file(path: &Path) -> tg::Result<()> {
	let file = std::fs::File::open(path).map_err(|error| {
		tg::error!(
			!error,
			path = %path.display(),
			"failed to open a sandbox path"
		)
	})?;
	file.sync_all().map_err(|error| {
		tg::error!(
			!error,
			path = %path.display(),
			"failed to sync a sandbox path"
		)
	})?;
	Ok(())
}

fn temporary_path(path: &Path) -> tg::Result<PathBuf> {
	let name = path.file_name().ok_or_else(|| {
		tg::error!(
			path = %path.display(),
			"failed to get the sandbox directory name"
		)
	})?;
	let mut temp_name = name.to_owned();
	temp_name.push(".tmp");
	let path = path.with_file_name(temp_name);
	Ok(path)
}

fn restore_rootfs_symlinks(rootfs_path: &Path) -> tg::Result<()> {
	let tg_path = rootfs_path.join("opt/tangram/bin/tg");
	std::fs::remove_file(&tg_path).ok();
	std::os::unix::fs::symlink("tangram", &tg_path)
		.map_err(|error| tg::error!(!error, "failed to restore the tg symlink"))?;
	Ok(())
}

fn musl_loader(libraries: &[libraries::Library]) -> Option<&libraries::Library> {
	libraries
		.iter()
		.find(|library| library.name.as_encoded_bytes().starts_with(b"ld-musl-"))
}

fn write_musl_launcher(rootfs_path: &Path, loader: &libraries::Library) -> tg::Result<()> {
	let loader = Path::new(&loader.name).display();
	let path = rootfs_path.join("opt/tangram/bin/tangram");
	let contents = format!(
		"#!/bin/sh\nexec /opt/tangram/lib/musl/{loader} --library-path /opt/tangram/lib/musl /opt/tangram/libexec/tangram \"$@\"\n"
	);
	std::fs::write(&path, contents).map_err(|error| {
		tg::error!(
			!error,
			path = %path.display(),
			"failed to write the musl launcher"
		)
	})?;
	Ok(())
}

fn stage_tangram(rootfs_path: &Path, tangram_path: &Path) -> tg::Result<()> {
	let path = rootfs_path.join("opt/tangram/libexec/tangram");
	std::fs::copy(tangram_path, &path).map_err(|error| {
		tg::error!(
			!error,
			from = %tangram_path.display(),
			to = %path.display(),
			"failed to stage the tangram executable"
		)
	})?;
	Ok(())
}

fn set_rootfs_permissions(
	rootfs_path: &Path,
	directory: &include_dir::Dir<'_>,
	permissions: &std::fs::Permissions,
) -> tg::Result<()> {
	for entry in directory.entries() {
		match entry {
			include_dir::DirEntry::Dir(directory) => {
				set_rootfs_permissions(rootfs_path, directory, permissions)?;
			},
			include_dir::DirEntry::File(file) => {
				let path = rootfs_path.join(file.path());
				std::fs::set_permissions(&path, permissions.clone()).map_err(|error| {
					tg::error!(
						!error,
						path = %path.display(),
						"failed to set sandbox file permissions"
					)
				})?;
			},
		}
	}
	Ok(())
}

fn create_rootfs_mountpoints(rootfs_path: &Path) -> tg::Result<()> {
	// Create the directory mountpoints.
	for path in [
		"/dev",
		"/dev/pts",
		"/mnt",
		"/mnt/host",
		"/mnt/root",
		"/proc",
		"/run",
		"/run/vmm",
		"/snapshot",
		"/sys",
		"/opt/tangram",
		"/tmp",
		"/opt/tangram/store",
		"/opt/tangram/libexec",
		"/opt/tangram/output",
	] {
		create_guest_directory(rootfs_path, Path::new(path))?;
	}

	// Create the file mountpoints.
	for path in [
		"/socket",
		"/etc/passwd",
		"/etc/nsswitch.conf",
		"/etc/resolv.conf",
		"/opt/tangram/libexec/tangram",
		"/opt/tangram/socket",
	] {
		create_guest_file(rootfs_path, Path::new(path))?;
	}

	Ok(())
}

fn create_guest_directory(root_path: &Path, guest_path: &Path) -> tg::Result<()> {
	let path = map_guest_path(root_path, guest_path)?;
	std::fs::create_dir_all(&path).map_err(|error| {
		tg::error!(
			!error,
			path = %path.display(),
			"failed to create a guest directory"
		)
	})?;
	Ok(())
}

fn create_guest_file(root_path: &Path, guest_path: &Path) -> tg::Result<()> {
	// Resolve the guest file path.
	let path = map_guest_path(root_path, guest_path)?;

	// Check the existing target.
	if let Ok(metadata) = std::fs::metadata(&path) {
		if metadata.is_dir() {
			return Err(tg::error!(
				path = %path.display(),
				"expected a guest file, but found a directory"
			));
		}
		return Ok(());
	}

	// Create the guest file.
	if let Some(parent) = path.parent() {
		std::fs::create_dir_all(parent).map_err(|error| {
			tg::error!(
				!error,
				path = %parent.display(),
				"failed to create a guest parent directory"
			)
		})?;
	}
	std::fs::OpenOptions::new()
		.create(true)
		.write(true)
		.truncate(false)
		.open(&path)
		.map_err(|error| {
			tg::error!(
				!error,
				path = %path.display(),
				"failed to create a guest file"
			)
		})?;

	Ok(())
}

fn map_guest_path(root_path: &Path, guest_path: &Path) -> tg::Result<PathBuf> {
	let suffix = guest_path.strip_prefix("/").map_err(|error| {
		tg::error!(
			!error,
			path = %guest_path.display(),
			"expected an absolute guest path"
		)
	})?;
	Ok(root_path.join(suffix))
}

#[cfg(test)]
mod tests {
	use {
		super::{LIBRARY_PATH, root_is_current},
		std::{fs, os::unix::fs::symlink, time::SystemTime},
		tangram_util::fs::Temp,
	};

	#[test]
	fn reject_linked_libraries_even_when_the_root_is_newer() {
		let temp = Temp::new().unwrap();
		let root = temp.path().join("root");
		let directory = root.join(LIBRARY_PATH);
		let musl = directory.join("musl");
		fs::create_dir_all(&musl).unwrap();
		let source = temp.path().join("host");
		fs::write(&source, b"library").unwrap();
		let current = || root_is_current(&root, SystemTime::UNIX_EPOCH, false).unwrap();
		for path in [directory, musl] {
			let target = path.join("libobsolete.so");
			fs::hard_link(&source, &target).unwrap();
			assert!(!current());
			fs::remove_file(&target).unwrap();
			symlink(&source, &target).unwrap();
			assert!(!current());
			fs::remove_file(&target).unwrap();
			fs::copy(&source, &target).unwrap();
			assert!(current());
		}
	}
}
