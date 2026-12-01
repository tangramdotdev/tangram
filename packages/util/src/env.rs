use std::{ffi::OsStr, os::unix::ffi::OsStrExt as _, path::PathBuf};

/// Get the path that runs the current executable, which is the Tangram wrapper when a wrapper started the executable through its dynamic loader.
pub fn current_exe() -> std::io::Result<PathBuf> {
	let path = std::env::current_exe()?;
	let path = strip_deleted(path);
	let path = std::fs::canonicalize(path)?;

	// Run the wrapper when a Tangram wrapper started this process through the dynamic loader, because then the process's executable is the loader, and the image does not run without the wrapper's library paths.
	#[cfg(target_os = "linux")]
	if let Some(identity) = std::env::var_os("TANGRAM_INJECTION_IDENTITY_PATH")
		&& current_image()? != path
	{
		let path = std::fs::canonicalize(identity)?;
		return Ok(path);
	}

	Ok(path)
}

/// Get the path of the file that holds the current executable's code, which is not the path that runs it when a Tangram wrapper starts the executable through its dynamic loader.
pub fn current_image() -> std::io::Result<PathBuf> {
	#[cfg(target_os = "linux")]
	{
		// Find the mapping of the file that holds this function's code.
		let address = current_image as *const () as usize;
		let maps = std::fs::read_to_string("/proc/self/maps")?;
		let path = maps
			.lines()
			.find_map(|line| image_path(line, address))
			.ok_or_else(|| {
				std::io::Error::new(
					std::io::ErrorKind::NotFound,
					"failed to find the mapping of the executable's code",
				)
			})?;
		let path = strip_deleted(path);
		let path = std::fs::canonicalize(path)?;

		Ok(path)
	}
	#[cfg(not(target_os = "linux"))]
	{
		current_exe()
	}
}

/// Get the path of the file of a line of `/proc/self/maps` if the line's mapping contains the address.
#[cfg(target_os = "linux")]
fn image_path(line: &str, address: usize) -> Option<PathBuf> {
	let mut fields = line.split_ascii_whitespace();
	let (start, end) = fields.next()?.split_once('-')?;
	let start = usize::from_str_radix(start, 16).ok()?;
	let end = usize::from_str_radix(end, 16).ok()?;
	if !(start..end).contains(&address) {
		return None;
	}
	let path = fields.nth(4)?;
	if !path.starts_with('/') {
		return None;
	}
	let offset = line.find(path)?;
	let path = PathBuf::from(&line[offset..]);
	Some(path)
}

/// Remove the suffix that Linux appends to the path of an executable that was deleted after it started.
fn strip_deleted(path: PathBuf) -> PathBuf {
	if !cfg!(target_os = "linux") || !path.as_os_str().as_encoded_bytes().ends_with(b" (deleted)") {
		return path;
	}
	let path = path.into_os_string();
	let path = path.as_encoded_bytes();
	let path = path.strip_suffix(b" (deleted)").unwrap();
	let path = OsStr::from_bytes(path);
	PathBuf::from(path)
}

#[cfg(test)]
mod tests {
	use super::*;

	// A process that its own executable started holds its code in that executable, and runs itself through it.
	#[test]
	fn test_current_image_of_plain_executable() {
		let executable = std::fs::canonicalize(std::env::current_exe().unwrap()).unwrap();
		assert_eq!(current_image().unwrap(), executable);
		assert_eq!(current_exe().unwrap(), executable);
	}

	// A process that a wrapper started through the dynamic loader holds its code in its executable, and runs itself through the wrapper.
	#[cfg(target_os = "linux")]
	#[test]
	fn test_current_image_through_loader() {
		// Report the paths when this is the child.
		if let Some(output) = std::env::var_os("TANGRAM_ENV_TEST_OUTPUT") {
			let report = format!(
				"{}\n{}\n",
				current_exe().unwrap().display(),
				current_image().unwrap().display(),
			);
			std::fs::write(output, report).unwrap();
			return;
		}

		// Find the dynamic loader that this process uses, and skip the test without one.
		let maps = std::fs::read_to_string("/proc/self/maps").unwrap();
		let Some(loader) = maps
			.lines()
			.filter_map(|line| line.split_ascii_whitespace().nth(5))
			.find(|path| path.contains("/ld-linux"))
		else {
			return;
		};

		// Run this test again through the loader, as a wrapper runs its executable, with the wrapper's identity.
		let executable = std::fs::canonicalize(std::env::current_exe().unwrap()).unwrap();
		let temp = std::env::temp_dir().join(format!("tangram_env_test_{}", std::process::id()));
		let wrapper = temp.join("wrapper");
		let output = temp.join("output");
		std::fs::create_dir_all(&temp).unwrap();
		std::fs::write(&wrapper, "").unwrap();
		let status = std::process::Command::new(loader)
			.arg(&executable)
			.args(["--exact", "env::tests::test_current_image_through_loader"])
			.env("TANGRAM_ENV_TEST_OUTPUT", &output)
			.env("TANGRAM_INJECTION_IDENTITY_PATH", &wrapper)
			.status()
			.unwrap();
		assert!(status.success());

		// Check that the child runs itself through the wrapper and finds its code in the executable.
		let report = std::fs::read_to_string(&output).unwrap();
		std::fs::remove_dir_all(&temp).unwrap();
		let wrapper = std::fs::canonicalize(&temp).unwrap_or(temp).join("wrapper");
		let mut lines = report.lines();
		assert_eq!(lines.next().map(PathBuf::from), Some(wrapper));
		assert_eq!(lines.next().map(PathBuf::from), Some(executable));
	}

	// A line of the memory map gives its file's path only for an address inside its mapping.
	#[cfg(target_os = "linux")]
	#[test]
	fn test_image_path() {
		let line = "55d0c0a00000-55d0c0b00000 r-xp 00001000 fd:01 123456                     /opt/tangram/libexec/tangram";
		assert_eq!(
			image_path(line, 0x55d0_c0a0_0010),
			Some(PathBuf::from("/opt/tangram/libexec/tangram")),
		);
		assert_eq!(image_path(line, 0x55d0_c0b0_0000), None);
		let line =
			"7ffd1c3fe000-7ffd1c400000 r-xp 00000000 00:00 0                          [vdso]";
		assert_eq!(image_path(line, 0x7ffd_1c3f_e010), None);
		let line = "7f0000000000-7f0000001000 rw-p 00000000 00:00 0 ";
		assert_eq!(image_path(line, 0x7f00_0000_0010), None);
	}
}
