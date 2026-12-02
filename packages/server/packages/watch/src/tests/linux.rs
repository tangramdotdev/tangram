use {crate::linux::Watcher, std::time::Duration, tangram_util::fs::Temp};

#[tokio::test]
async fn replacing_a_watched_directory_releases_the_moved_inode() {
	// Watch the directory without watching its parent.
	let temp = Temp::new().unwrap();
	let path = temp.path().join("directory");
	std::fs::create_dir_all(&path).unwrap();
	let mut watcher = Watcher::new().unwrap();
	watcher.watch_path(&path, false).unwrap();

	// Replace the directory repeatedly while keeping the moved directories alive.
	for index in 0..3 {
		let moved = temp.path().join(format!("moved{index}"));
		std::fs::rename(&path, &moved).unwrap();
		std::fs::create_dir(&path).unwrap();
		watcher.watch_path(&path, false).unwrap();
	}

	// Changes in the moved directories must not be reported as changes in the replacement.
	for index in 0..3 {
		std::fs::write(temp.path().join(format!("moved{index}/old")), "old").unwrap();
	}
	let current = path.join("current");
	std::fs::write(&current, "current").unwrap();
	let mut buffer = vec![0u8; 4096];
	'outer: loop {
		let size = tokio::time::timeout(
			Duration::from_secs(10),
			Watcher::read(&watcher.fd(), &mut buffer),
		)
		.await
		.unwrap()
		.unwrap();
		for event in watcher.events(&buffer[..size]) {
			assert!(!event.paths.iter().any(|path| path.ends_with("old")));
			if event.paths.contains(&current) {
				break 'outer;
			}
		}
	}
}
