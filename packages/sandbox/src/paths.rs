use {
	crate::Sandbox,
	std::path::{Path, PathBuf},
	tangram_client::prelude::*,
};

impl Sandbox {
	/// Get the host directories that the sandbox shares at guest paths, as mounts from the host path to the guest path, which are the user mounts, the temporary and output directories, and the store.
	#[must_use]
	pub fn directories(&self) -> Vec<tg::sandbox::Mount> {
		#[cfg(target_os = "macos")]
		{
			let root = tg::sandbox::Mount {
				readonly: false,
				source: self.0.arg.path.clone(),
				target: self.0.arg.path.clone(),
			};
			let mounts = self.0.arg.mounts.iter().map(|mount| tg::sandbox::Mount {
				readonly: mount.readonly,
				source: mount.source.clone(),
				target: mount.source.clone(),
			});
			std::iter::once(root).chain(mounts).collect()
		}

		#[cfg(target_os = "linux")]
		{
			let mut directories = self.0.arg.mounts.clone();
			directories.extend([
				tg::sandbox::Mount {
					readonly: false,
					source: Self::host_tmp_path_from_root(&self.host_filesystem_path()),
					target: self.guest_tmp_path(),
				},
				tg::sandbox::Mount {
					readonly: false,
					source: self.host_output_path(),
					target: self.guest_output_path(),
				},
				tg::sandbox::Mount {
					readonly: true,
					source: self.0.arg.store_path.clone(),
					target: self.guest_store_path(),
				},
			]);
			directories
		}
	}

	#[must_use]
	pub fn guest_store_path(&self) -> PathBuf {
		Self::guest_store_path_from_host_store_path(&self.0.arg.store_path)
	}

	#[must_use]
	pub fn guest_output_path(&self) -> PathBuf {
		Self::guest_output_path_from_root(&self.0.arg.path)
	}

	#[must_use]
	pub fn guest_output_path_for_process(&self, process: &crate::Process) -> PathBuf {
		self.guest_output_path().join(process.index.to_string())
	}

	#[must_use]
	pub fn guest_tangram_socket_path(&self) -> PathBuf {
		Self::guest_tangram_socket_path_from_root(&self.0.arg.path)
	}

	#[must_use]
	pub fn guest_tangram_path(&self) -> PathBuf {
		Self::guest_tangram_path_from_host_tangram_path(&self.0.arg.tangram_path)
	}

	#[must_use]
	pub fn guest_tmp_path(&self) -> PathBuf {
		Self::guest_tmp_path_from_root(&self.0.arg.path)
	}

	#[must_use]
	pub fn host_output_path(&self) -> PathBuf {
		Self::host_output_path_from_root(&self.host_filesystem_path())
	}

	#[must_use]
	pub fn host_output_path_for_process(&self, process: &crate::Process) -> PathBuf {
		self.host_output_path().join(process.index.to_string())
	}

	#[must_use]
	pub fn host_scratch_path(&self) -> PathBuf {
		Self::host_scratch_path_from_root(&self.host_filesystem_path())
	}

	#[must_use]
	pub fn host_tangram_socket_path(&self) -> PathBuf {
		Self::host_tangram_socket_path_from_root(&self.host_filesystem_path())
	}

	#[must_use]
	fn host_filesystem_path(&self) -> PathBuf {
		#[cfg(target_os = "linux")]
		if let Some(filesystem) = &self.0.filesystem {
			return filesystem.path();
		}
		self.0.arg.path.clone()
	}

	#[must_use]
	pub(crate) fn guest_store_path_from_host_store_path(store_path: &Path) -> PathBuf {
		#[cfg(target_os = "macos")]
		{
			store_path.to_owned()
		}
		#[cfg(target_os = "linux")]
		{
			let _ = store_path;
			"/opt/tangram/store".into()
		}
	}

	#[must_use]
	#[cfg_attr(not(target_os = "linux"), expect(dead_code))]
	pub(crate) fn guest_libexec_tangram_path() -> PathBuf {
		"/opt/tangram/libexec/tangram".into()
	}

	#[must_use]
	#[cfg_attr(not(target_os = "linux"), expect(dead_code))]
	#[cfg_attr(target_os = "linux", allow(dead_code))]
	pub(crate) fn guest_listen_path_from_root(root_path: &Path) -> PathBuf {
		#[cfg(target_os = "macos")]
		{
			Self::host_listen_path_from_root(root_path)
		}
		#[cfg(target_os = "linux")]
		{
			let _ = root_path;
			"/socket".into()
		}
	}

	#[must_use]
	pub fn guest_output_path_from_root(root_path: &Path) -> PathBuf {
		#[cfg(target_os = "macos")]
		{
			Self::host_output_path_from_root(root_path)
		}
		#[cfg(target_os = "linux")]
		{
			let _ = root_path;
			"/opt/tangram/output".into()
		}
	}

	#[must_use]
	pub(crate) fn guest_ssl_cert_dir() -> PathBuf {
		#[cfg(target_os = "macos")]
		{
			"/etc/ssl/certs".into()
		}
		#[cfg(target_os = "linux")]
		{
			"/opt/tangram/etc/ssl/certs".into()
		}
	}

	#[must_use]
	pub fn guest_tangram_socket_path_from_root(root_path: &Path) -> PathBuf {
		#[cfg(target_os = "macos")]
		{
			Self::host_tangram_socket_path_from_root(root_path)
		}
		#[cfg(target_os = "linux")]
		{
			let _ = root_path;
			"/opt/tangram/socket".into()
		}
	}

	#[must_use]
	pub fn guest_tangram_path_from_host_tangram_path(tangram_path: &Path) -> PathBuf {
		#[cfg(target_os = "macos")]
		{
			tangram_path.to_owned()
		}
		#[cfg(target_os = "linux")]
		{
			let _ = tangram_path;
			"/opt/tangram/bin/tangram".into()
		}
	}

	#[must_use]
	pub(crate) fn guest_tmp_path_from_root(root_path: &Path) -> PathBuf {
		#[cfg(target_os = "macos")]
		{
			Self::host_tmp_path_from_root(root_path)
		}
		#[cfg(target_os = "linux")]
		{
			let _ = root_path;
			"/tmp".into()
		}
	}

	#[must_use]
	pub(crate) fn host_etc_path_from_root(root_path: &Path) -> PathBuf {
		root_path.join("etc")
	}

	#[must_use]
	#[cfg_attr(not(target_os = "linux"), expect(dead_code))]
	pub(crate) fn host_filesystem_path_from_root(root_path: &Path) -> PathBuf {
		root_path.join("filesystem")
	}

	#[must_use]
	#[cfg_attr(target_os = "linux", allow(dead_code))]
	pub(crate) fn host_listen_path_from_root(root_path: &Path) -> PathBuf {
		root_path.join("socket")
	}

	#[must_use]
	#[cfg_attr(not(target_os = "linux"), expect(dead_code))]
	pub(crate) fn host_nsswitch_path_from_root(root_path: &Path) -> PathBuf {
		Self::host_etc_path_from_root(root_path).join("nsswitch.conf")
	}

	#[must_use]
	pub(crate) fn host_output_path_from_root(root_path: &Path) -> PathBuf {
		root_path.join("output")
	}

	#[must_use]
	#[cfg_attr(not(target_os = "linux"), expect(dead_code))]
	pub(crate) fn host_passwd_path_from_root(root_path: &Path) -> PathBuf {
		Self::host_etc_path_from_root(root_path).join("passwd")
	}

	#[cfg(target_os = "macos")]
	#[must_use]
	pub(crate) fn host_profile_path_from_root(root_path: &Path) -> PathBuf {
		root_path.join("sandbox.sb")
	}

	#[must_use]
	#[cfg_attr(not(target_os = "linux"), expect(dead_code))]
	#[cfg_attr(target_os = "linux", allow(dead_code))]
	pub(crate) fn host_resolv_conf_path_from_root(root_path: &Path) -> PathBuf {
		Self::host_etc_path_from_root(root_path).join("resolv.conf")
	}

	#[must_use]
	pub(crate) fn host_scratch_path_from_root(root_path: &Path) -> PathBuf {
		root_path.join("scratch")
	}

	#[must_use]
	pub fn host_tangram_socket_path_from_root(root_path: &Path) -> PathBuf {
		#[cfg(target_os = "macos")]
		{
			root_path.join("tg")
		}
		#[cfg(target_os = "linux")]
		{
			Self::host_upper_path_from_root(root_path).join("opt/tangram/socket")
		}
	}

	#[must_use]
	pub(crate) fn host_tmp_path_from_root(root_path: &Path) -> PathBuf {
		root_path.join("tmp")
	}

	#[must_use]
	#[cfg_attr(not(target_os = "linux"), expect(dead_code))]
	pub(crate) fn host_upper_path_from_root(root_path: &Path) -> PathBuf {
		root_path.join("upper")
	}

	#[must_use]
	#[cfg_attr(not(target_os = "linux"), expect(dead_code))]
	pub(crate) fn host_work_path_from_root(root_path: &Path) -> PathBuf {
		root_path.join("work")
	}
}
