use {
	super::*,
	std::os::unix::fs::{MetadataExt as _, PermissionsExt as _},
};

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

// Operations with another user's credentials are refused where the user would be while the calling thread remains root throughout. This test requires root.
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
			// The private file is refused through Filesystem, while the calling thread itself remains root.
			assert!(filesystem.open(&file).is_err());
			assert!(filesystem.metadata(&file).is_err());
			assert_eq!(std::fs::read(&file).unwrap(), b"secret");

			// A file created directly by the server thread is owned by root.
			let created = shared.join("server");
			std::fs::File::create(&created).unwrap();
			let metadata = std::fs::metadata(&created).unwrap();
			assert_eq!(metadata.uid(), 0);
			assert_eq!(metadata.gid(), 0);

			// A file created through Filesystem is owned by nobody.
			let created = shared.join("created");
			let created_file = filesystem.create_new(&created)?;
			let metadata = created_file.metadata().unwrap();
			assert_eq!(metadata.uid(), NOBODY);
			assert_eq!(metadata.gid(), NOBODY);

			// Batched creations also run under nobody while the thread stays root.
			let mut batch = filesystem.batch();
			let batched_dir = shared.join("batched_dir");
			batch.mkdir(&batched_dir)?;
			let batched_file = shared.join("batched_file");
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
			assert_eq!(std::fs::metadata(&batched_dir).unwrap().uid(), NOBODY);
			assert_eq!(std::fs::metadata(&batched_file).unwrap().uid(), NOBODY);
			assert_eq!(std::fs::read(&batched_file).unwrap(), b"batched");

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
