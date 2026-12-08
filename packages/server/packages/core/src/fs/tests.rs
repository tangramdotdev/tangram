use {
	super::*,
	std::os::unix::fs::{MetadataExt as _, PermissionsExt as _},
};

#[cfg(target_os = "linux")]
use std::{os::fd::OwnedFd, sync::Arc};

#[tokio::test]
async fn open_acts_as_the_server_without_credentials() {
	let temp = tempfile::tempdir().unwrap();
	let path = temp.path().join("file");
	std::fs::write(&path, "hello").unwrap();
	let filesystem = Filesystem::host(None);
	let contents = tokio::task::spawn_blocking(move || {
		let mut file = filesystem.open(&path)?;
		let mut contents = String::new();
		std::io::Read::read_to_string(&mut file, &mut contents).unwrap();
		Ok::<_, tg::Error>(contents)
	})
	.await
	.unwrap()
	.unwrap();
	assert_eq!(contents, "hello");
}

#[test]
fn filesystem_refuses_a_relative_path() {
	let filesystem = Filesystem::host(None);
	let result = filesystem.metadata(Path::new("relative"));
	assert!(result.is_err());
}

// Operations with client credentials enforce the client's permissions and ownership via io_uring personality while the calling thread continues acting as root. This test requires root.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn client_credentials_enforce_permissions_while_thread_stays_root() {
	// SAFETY: This call has no preconditions.
	if unsafe { libc::geteuid() } != 0 {
		return;
	}
	const NOBODY: u32 = 65534;
	const GROUP: u32 = 54321;

	// Create a private directory with a file, a shared directory, and a directory of a group.
	let temp = tempfile::tempdir().unwrap();
	std::fs::set_permissions(temp.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
	let private = temp.path().join("private");
	std::fs::create_dir(&private).unwrap();
	std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700)).unwrap();
	let file = private.join("file");
	std::fs::write(&file, "secret").unwrap();
	let shared = temp.path().join("shared");
	std::fs::create_dir(&shared).unwrap();
	std::fs::set_permissions(&shared, std::fs::Permissions::from_mode(0o777)).unwrap();
	let group = temp.path().join("group");
	std::fs::create_dir(&group).unwrap();
	std::os::unix::fs::chown(&group, Some(0), Some(GROUP)).unwrap();
	std::fs::set_permissions(&group, std::fs::Permissions::from_mode(0o770)).unwrap();

	// Act as nobody without the group.
	let credentials = Credentials {
		gid: NOBODY,
		groups: Vec::new(),
		uid: NOBODY,
	};
	let filesystem = Filesystem::host(Some(credentials));
	tokio::task::spawn_blocking({
		let file = file.clone();
		let group = group.clone();
		let shared = shared.clone();
		move || {
			// The private file is refused through the caller's filesystem.
			assert!(filesystem.open(&file).is_err());
			assert!(filesystem.metadata(&file).is_err());
			assert!(filesystem.read(&file).is_err());

			// The thread itself remains root throughout, so direct server reads succeed without switching.
			let contents = std::fs::read(&file).unwrap();
			assert_eq!(contents, b"secret");

			// A file that the server creates directly is owned by root.
			let created = shared.join("server");
			std::fs::File::create(&created).unwrap();
			let metadata = std::fs::metadata(&created).unwrap();
			assert_eq!(metadata.uid(), 0);
			assert_eq!(metadata.gid(), 0);

			// A file created through the caller's filesystem is owned by nobody.
			let created = shared.join("created");
			let created = filesystem.create_new(&created)?;
			let metadata = created.metadata().unwrap();
			assert_eq!(metadata.uid(), NOBODY);
			assert_eq!(metadata.gid(), NOBODY);

			// Batched creations are owned by nobody.
			let batched_dir = shared.join("batched_dir");
			let batched_file = shared.join("batched_file");
			let batched_link = shared.join("batched_link");
			let mut batch = filesystem.batch();
			batch.mkdir(&batched_dir)?;
			batch.symlink(Path::new("batched_file"), &batched_link)?;
			batch.create(&batched_file)?;
			let files = batch.flush()?;
			assert_eq!(files.len(), 1);
			std::io::Write::write_all(&mut &files[0], b"batched").unwrap();
			let results = filesystem.set_xattrs(&[(&files[0], "user.tangram.test", b"value")])?;
			assert_eq!(results.len(), 1);
			if results[0].is_ok() {
				let value = xattr::get(&batched_file, "user.tangram.test").unwrap();
				assert_eq!(value.as_deref(), Some(b"value".as_slice()));
			}
			let metadata = std::fs::metadata(&batched_dir).unwrap();
			assert_eq!(metadata.uid(), NOBODY);
			assert_eq!(metadata.gid(), NOBODY);
			let metadata = std::fs::metadata(&batched_file).unwrap();
			assert_eq!(metadata.uid(), NOBODY);
			assert_eq!(metadata.gid(), NOBODY);
			assert_eq!(std::fs::read(&batched_file).unwrap(), b"batched");
			let metadata = std::fs::symlink_metadata(&batched_link).unwrap();
			assert_eq!(metadata.uid(), NOBODY);
			assert_eq!(metadata.gid(), NOBODY);

			// The directory of the group is refused.
			assert!(filesystem.create_new(&group.join("refused")).is_err());

			Ok::<_, tg::Error>(())
		}
	})
	.await
	.unwrap()
	.unwrap();

	// Act as nobody with the group.
	let credentials = Credentials {
		gid: NOBODY,
		groups: vec![GROUP],
		uid: NOBODY,
	};
	let filesystem = Filesystem::host(Some(credentials));
	tokio::task::spawn_blocking({
		let group = group.clone();
		move || {
			let path = group.join("allowed");
			filesystem.create_new(&path)?;
			Ok::<_, tg::Error>(())
		}
	})
	.await
	.unwrap()
	.unwrap();
	let metadata = std::fs::metadata(group.join("allowed")).unwrap();
	assert_eq!(metadata.uid(), NOBODY);

	// The calling thread still acts as root.
	assert_eq!(std::fs::read(&file).unwrap(), b"secret");
}

// Create a directory to serve as a sandbox's root, with a file inside it, a secret outside it, and hostile symlinks that lead outside it.
#[cfg(target_os = "linux")]
fn hostile_root() -> (tempfile::TempDir, PathBuf) {
	let temp = tempfile::tempdir().unwrap();
	let root = temp.path().join("root");
	std::fs::create_dir_all(root.join("directory")).unwrap();
	std::fs::write(root.join("directory/file"), "inside").unwrap();
	std::fs::write(temp.path().join("secret"), "outside").unwrap();
	std::os::unix::fs::symlink(temp.path().join("secret"), root.join("absolute")).unwrap();
	std::os::unix::fs::symlink("../../secret", root.join("directory/relative")).unwrap();
	std::os::unix::fs::symlink(temp.path(), root.join("outside")).unwrap();
	std::os::unix::fs::symlink("/proc/self/root", root.join("magic")).unwrap();
	(temp, root)
}

#[cfg(target_os = "linux")]
fn chroot_filesystem(root: &Path) -> Filesystem {
	let fd: OwnedFd = File::open(root).unwrap().into();
	Filesystem::new(None, Root::Chroot(Arc::new(fd)))
}

// A chroot root resolves a path as the sandbox does, so that traversals and symlinks stay inside the root.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn chroot_root_confines_traversals_and_symlinks() {
	let (_temp, root) = hostile_root();
	let filesystem = chroot_filesystem(&root);
	let output = tokio::task::spawn_blocking(move || {
		// A path inside the root reads the file.
		let inside = filesystem.read(Path::new("/directory/file"))?;
		assert_eq!(inside, b"inside");

		// A traversal above the root stays at the root.
		let traversal = filesystem.read(Path::new("/../../directory/file"))?;
		assert_eq!(traversal, b"inside");
		assert!(filesystem.try_read(Path::new("/../secret"))?.is_none());

		// An absolute symlink and a relative symlink resolve inside the root.
		assert!(filesystem.try_read(Path::new("/absolute"))?.is_none());
		assert!(
			filesystem
				.try_read(Path::new("/directory/relative"))?
				.is_none()
		);
		assert!(filesystem.try_read(Path::new("/outside/secret"))?.is_none());

		// A magic link is refused.
		assert!(filesystem.read_dir(Path::new("/magic")).is_err());

		// Canonical paths are the sandbox's paths.
		let canonical = filesystem.canonicalize(Path::new("/directory/../directory/file"))?;
		assert_eq!(canonical, Path::new("/directory/file"));
		let canonical = filesystem.canonicalize_parent(Path::new("/directory/relative"))?;
		assert_eq!(canonical, Path::new("/directory/relative"));

		// A write through a symlink that leads outside the root stays inside it, where the symlink's target does not exist.
		assert!(
			filesystem
				.create_dir_all(Path::new("/outside/created"))
				.is_err()
		);
		assert!(
			filesystem
				.write(Path::new("/absolute"), b"written")
				.is_err()
		);

		Ok::<_, tg::Error>(())
	})
	.await
	.unwrap();
	output.unwrap();
	assert_eq!(
		std::fs::read_to_string(root.parent().unwrap().join("secret")).unwrap(),
		"outside"
	);
	assert!(!root.parent().unwrap().join("created").exists());
}

// A chroot root removes a directory through its descriptors, without following a symlink inside it.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn chroot_root_removes_without_following_symlinks() {
	let (_temp, root) = hostile_root();
	let filesystem = chroot_filesystem(&root);
	tokio::task::spawn_blocking({
		let filesystem = filesystem.clone();
		move || filesystem.remove(Path::new("/outside"))
	})
	.await
	.unwrap()
	.unwrap();
	tokio::task::spawn_blocking(move || filesystem.remove(Path::new("/directory")))
		.await
		.unwrap()
		.unwrap();
	assert!(root.parent().unwrap().join("secret").exists());
	assert!(!root.join("directory").exists());
}

// A mounts root maps the longest matching prefix, confines the rest beneath it, refuses a path under no prefix, and refuses a write to a read-only mount.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn mounts_root_maps_the_longest_prefix() {
	let (temp, root) = hostile_root();
	let nested = temp.path().join("nested");
	std::fs::create_dir(&nested).unwrap();
	std::fs::write(nested.join("file"), "nested").unwrap();
	let mounts = vec![
		Mount {
			readonly: false,
			source: root.clone(),
			target: PathBuf::from("/mnt"),
		},
		Mount {
			readonly: true,
			source: nested.clone(),
			target: PathBuf::from("/mnt/directory/nested"),
		},
	];
	let filesystem = Filesystem::new(None, Root::Mounts(mounts));
	tokio::task::spawn_blocking(move || {
		// The longest prefix wins.
		let contents = filesystem.read(Path::new("/mnt/directory/nested/file"))?;
		assert_eq!(contents, b"nested");
		let contents = filesystem.read(Path::new("/mnt/directory/file"))?;
		assert_eq!(contents, b"inside");

		// A traversal and symlinks stay beneath the directory.
		assert!(filesystem.try_read(Path::new("/mnt/../secret"))?.is_none());
		assert!(filesystem.try_read(Path::new("/mnt/absolute"))?.is_none());
		assert!(
			filesystem
				.try_read(Path::new("/mnt/directory/relative"))?
				.is_none()
		);

		// A path under no prefix is not found.
		assert!(!filesystem.is_reachable(Path::new("/etc/passwd")));
		assert!(filesystem.read(Path::new("/etc/passwd")).is_err());
		assert!(filesystem.try_read(Path::new("/etc/passwd"))?.is_none());

		// A write to a read-only directory is refused.
		assert!(
			filesystem
				.write(Path::new("/mnt/directory/nested/new"), b"")
				.is_err()
		);

		// Canonical paths are the sandbox's paths, and a traversal stays beneath the matched directory.
		let canonical = filesystem.canonicalize(Path::new("/mnt/directory/../directory/file"))?;
		assert_eq!(canonical, Path::new("/mnt/directory/file"));
		let canonical = filesystem.canonicalize(Path::new("/mnt/directory/nested/../file"))?;
		assert_eq!(canonical, Path::new("/mnt/directory/nested/file"));

		Ok::<_, tg::Error>(())
	})
	.await
	.unwrap()
	.unwrap();
	assert!(!nested.join("new").exists());
}

// The store alias maps the caller's store path to the server's directory, read-only, and maps the server's path back.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn store_alias_maps_the_store() {
	let (temp, root) = hostile_root();
	let store = temp.path().join("store");
	std::fs::create_dir(&store).unwrap();
	std::fs::write(store.join("artifact"), "artifact").unwrap();
	let filesystem = chroot_filesystem(&root)
		.with_server_store_paths(vec![store.clone()])
		.with_store_alias(PathBuf::from("/opt/tangram/store"), store.clone());
	assert_eq!(
		filesystem.client_path(&store.join("artifact")),
		Path::new("/opt/tangram/store/artifact")
	);
	tokio::task::spawn_blocking(move || {
		let contents = filesystem.read(Path::new("/opt/tangram/store/artifact"))?;
		assert_eq!(contents, b"artifact");
		assert!(
			filesystem
				.try_read(Path::new("/opt/tangram/store/../../../secret"))?
				.is_none()
		);
		assert!(
			filesystem
				.write(Path::new("/opt/tangram/store/new"), b"")
				.is_err()
		);
		Ok::<_, tg::Error>(())
	})
	.await
	.unwrap()
	.unwrap();
	assert!(!store.join("new").exists());
}

// The allow-list finds the longest mount that contains a path, and nothing for a path outside every mount.
#[test]
fn find_mount_finds_the_longest_mount() {
	let mounts = vec![
		Mount {
			readonly: false,
			source: PathBuf::from("/a"),
			target: PathBuf::from("/a"),
		},
		Mount {
			readonly: true,
			source: PathBuf::from("/a/b"),
			target: PathBuf::from("/a/b"),
		},
	];
	let mount = find_mount(&mounts, Path::new("/a/b/c")).unwrap();
	assert!(mount.readonly);
	let mount = find_mount(&mounts, Path::new("/a/c")).unwrap();
	assert!(!mount.readonly);
	assert!(find_mount(&mounts, Path::new("/ab")).is_none());
	assert!(find_mount(&mounts, Path::new("/b")).is_none());
}
