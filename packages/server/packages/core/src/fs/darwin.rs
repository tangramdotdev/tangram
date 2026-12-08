use {
	super::{Mount, Store, Target},
	std::{
		borrow::Cow,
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

/// Get the object that a path of a client in a seatbelt sandbox names, which is the path with its symlinks resolved, if it is in one of the sandbox's mounts. The path is resolved and checked before it is used, so a client that replaces a component with a symlink in between can redirect the operation.
pub(super) fn target<'a>(
	store: &'a Store,
	mounts: &'a [Mount],
	path: &'a Path,
	follow: bool,
) -> std::io::Result<Target<'a>> {
	// Map the client's path of the store to the server's directory.
	if let Some(alias) = &store.alias
		&& let Ok(rest) = path.strip_prefix(&alias.client)
	{
		if rest
			.components()
			.any(|component| matches!(component, std::path::Component::ParentDir))
		{
			return Err(not_in_sandbox());
		}
		let path = Cow::Owned(alias.server.join(rest));
		return Ok(Target::Path {
			path,
			readonly: true,
		});
	}

	// Resolve the path's symlinks, following a final symlink only if the operation follows it.
	let resolved = if follow {
		match tangram_util::fs::canonicalize_sync(path) {
			Ok(resolved) => resolved,
			Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
				tangram_util::fs::canonicalize_parent_sync(path)?
			},
			Err(error) => {
				return Err(error);
			},
		}
	} else {
		tangram_util::fs::canonicalize_parent_sync(path)?
	};

	// Refuse a path that is not in one of the sandbox's mounts.
	let mount = super::find_mount(mounts, &resolved).ok_or_else(not_in_sandbox)?;
	let readonly = mount.readonly;

	Ok(Target::Path {
		path: Cow::Owned(resolved),
		readonly,
	})
}

// Create the error for a path that is not in the sandbox, which the client cannot find.
fn not_in_sandbox() -> std::io::Error {
	let error = tg::error!("the path is not in the sandbox");
	std::io::Error::new(std::io::ErrorKind::NotFound, error)
}
