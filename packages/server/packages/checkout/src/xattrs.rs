use {
	std::{
		fs::OpenOptions,
		path::{Path, PathBuf},
	},
	tangram_client::{file::xattrs::Object as _, prelude::*},
	tangram_server_core::fs::Filesystem,
	xattr::FileExt as _,
};

const PROBE_XATTR_NAME: &str = "user.tangram.probe";

pub(crate) fn probe(directory: &Path) -> tg::Result<tg::file::xattrs::Options> {
	// Create the probe file.
	let path = probe_path(directory);
	let file = OpenOptions::new()
		.create_new(true)
		.write(true)
		.open(&path)
		.map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to create the xattr probe file"),
		)?;
	std::fs::remove_file(&path).map_err(
		|error| tg::error!(!error, path = %path.display(), "failed to unlink the xattr probe file"),
	)?;

	probe_file(&path, |value| file.set_xattr(PROBE_XATTR_NAME, value))
}

pub(crate) fn probe_with_filesystem(
	filesystem: &Filesystem,
	directory: &Path,
) -> tg::Result<tg::file::xattrs::Options> {
	// Create the probe file as the client.
	let path = probe_path(directory);
	let file = filesystem
		.create_new(&path)
		.map_err(|error| tg::error!(!error, "failed to create the xattr probe file"))?;
	filesystem
		.remove_file(&path)
		.map_err(|error| tg::error!(!error, "failed to unlink the xattr probe file"))?;

	probe_file(&path, |value| {
		filesystem.file_xattrs(&file).set(PROBE_XATTR_NAME, value)
	})
}

fn probe_path(directory: &Path) -> PathBuf {
	let name = format!(".tangram-xattr-probe-{}", uuid::Uuid::now_v7());
	directory.join(name)
}

fn probe_file(
	path: &Path,
	mut set: impl FnMut(&[u8]) -> std::io::Result<()>,
) -> tg::Result<tg::file::xattrs::Options> {
	// Find a supported value size.
	let value = vec![0; tg::file::xattrs::MAX_VALUE_SIZE];
	let mut max_value_size = value.len();
	loop {
		match set(&value[..max_value_size]) {
			Ok(()) => break,
			Err(error) if tg::file::xattrs::is_capacity_error(&error) && max_value_size > 1 => {
				max_value_size /= 2;
			},
			Err(error) => {
				return Err(tg::error!(
					!error,
					path = %path.display(),
					"failed to probe the xattr value size"
				));
			},
		}
	}

	let options = tg::file::xattrs::Options { max_value_size };

	Ok(options)
}
