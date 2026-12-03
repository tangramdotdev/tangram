use {
	std::path::{Path, PathBuf},
	tangram_client::prelude::*,
};

/// The sibling of a file with the `lock` extension, which is the file's lockfile only if it is a lock.
pub enum FileLockfile {
	/// There is nothing at the path.
	Absent,

	/// The file at the path is a lock.
	Lock(tg::graph::data::Leaf),

	/// The path has something that is not a lock, such as a `Cargo.lock` beside a `Cargo.toml`, or the file itself has the `lock` extension.
	Other,
}

pub fn try_read_lock(path: &Path) -> tg::Result<Option<tg::graph::data::Leaf>> {
	// Try to read the lock contents. A file's lock is in its lockfile if it has one, and in its lockattr otherwise.
	let contents = if path.is_dir() {
		try_read_lockfile(&path.join(tg::module::LOCKFILE_FILE_NAME))?
	} else if std::fs::metadata(path).is_ok_and(|metadata| metadata.is_file()) {
		match read_file_lockfile(path)? {
			FileLockfile::Absent | FileLockfile::Other => {
				tg::file::xattrs::read_lock(path).ok().flatten()
			},
			FileLockfile::Lock(lock) => return Ok(Some(lock)),
		}
	} else {
		None
	};

	// Return early if no contents found.
	let Some(contents) = contents else {
		return Ok(None);
	};

	// Deserialize the lock.
	let lock = serde_json::from_slice::<tg::graph::data::Leaf>(&contents).map_err(
		|error| tg::error!(!error, path = %path.display(), "failed to deserialize the lock"),
	)?;

	Ok(Some(lock))
}

/// Read the sibling of a file with the `lock` extension.
pub fn read_file_lockfile(path: &Path) -> tg::Result<FileLockfile> {
	// Get the lockfile path.
	let Some(lockfile_path) = file_lockfile_path(path) else {
		return Ok(FileLockfile::Other);
	};

	// Read the sibling only if it is a regular file, so that a FIFO or a socket is never opened.
	match std::fs::metadata(&lockfile_path) {
		Ok(metadata) if metadata.is_file() => (),
		Ok(_) => return Ok(FileLockfile::Other),
		Err(error)
			if matches!(
				error.kind(),
				std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
			) =>
		{
			return Ok(FileLockfile::Absent);
		},
		Err(error) => {
			return Err(
				tg::error!(!error, path = %lockfile_path.display(), "failed to get the lockfile's metadata"),
			);
		},
	}
	let Some(contents) = try_read_lockfile(&lockfile_path)? else {
		return Ok(FileLockfile::Absent);
	};

	// The sibling is the file's lockfile only if it deserializes as a lock.
	let lockfile = match serde_json::from_slice::<tg::graph::data::Leaf>(&contents) {
		Ok(lock) => FileLockfile::Lock(lock),
		Err(_) => FileLockfile::Other,
	};

	Ok(lockfile)
}

/// Get the path of the lockfile of a checkin root, which is `tangram.lock` in a directory and the file's lockfile path for a file.
#[must_use]
pub fn lockfile_path(path: &Path) -> Option<PathBuf> {
	if path.is_dir() {
		Some(path.join(tg::module::LOCKFILE_FILE_NAME))
	} else {
		file_lockfile_path(path)
	}
}

/// Get the path of the lockfile of a file, which is its sibling with the `lock` extension. A file with the `lock` extension in any case has none, because that path is the file itself on a case-insensitive file system.
#[must_use]
pub fn file_lockfile_path(path: &Path) -> Option<PathBuf> {
	if path
		.extension()
		.is_some_and(|extension| extension.eq_ignore_ascii_case("lock"))
	{
		return None;
	}
	Some(path.with_extension("lock"))
}

fn try_read_lockfile(path: &Path) -> tg::Result<Option<Vec<u8>>> {
	match std::fs::read(path) {
		Ok(contents) => Ok(Some(contents)),
		Err(error)
			if matches!(
				error.kind(),
				std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
			) =>
		{
			Ok(None)
		},
		Err(error) => {
			Err(tg::error!(!error, path = %path.display(), "failed to read the lockfile"))
		},
	}
}
