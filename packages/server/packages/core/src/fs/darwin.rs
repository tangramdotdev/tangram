use {
	std::{
		ffi::CString,
		fs::File,
		os::{fd::AsRawFd as _, unix::ffi::OsStrExt as _},
		path::Path,
	},
	tangram_client::prelude::*,
};

/// Create a file as a clone of a source file.
pub(super) fn clone_file(source: &File, path: &Path) -> std::io::Result<File> {
	let cstring = CString::new(path.as_os_str().as_bytes()).map_err(std::io::Error::other)?;
	// SAFETY: The descriptor is open and the path is a valid C string.
	let ret =
		unsafe { libc::fclonefileat(source.as_raw_fd(), libc::AT_FDCWD, cstring.as_ptr(), 0) };
	if ret != 0 {
		return Err(std::io::Error::last_os_error());
	}
	let file = File::open(path)?;
	Ok(file)
}

/// Create the error for a job that would act with another user's credentials, which a server on macOS does not support.
pub(super) fn unsupported() -> tg::Error {
	tg::error!("a server on macos cannot act on the filesystem as another user")
}
