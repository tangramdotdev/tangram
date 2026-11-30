use {
	crate::linux::Watcher,
	std::{
		sync::{Arc, atomic::AtomicBool},
		time::Duration,
	},
	tangram_util::fs::Temp,
	tokio::sync::mpsc,
};

#[tokio::test]
async fn replacing_a_watched_directory_releases_the_moved_inode() {
	// Watch the directory without watching its parent.
	let temp = Temp::new().unwrap();
	let path = temp.path().join("directory");
	std::fs::create_dir_all(&path).unwrap();
	let (sender, mut receiver) = mpsc::channel(64);
	let overflowed = Arc::new(AtomicBool::new(false));
	let watcher = Watcher::new(path.clone(), sender, overflowed).unwrap();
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
	loop {
		let message = tokio::time::timeout(Duration::from_secs(10), receiver.recv())
			.await
			.unwrap()
			.unwrap();
		let crate::watch::Message::Event { event, .. } = message else {
			continue;
		};
		assert!(!event.paths.iter().any(|path| path.ends_with("old")));
		if event.paths.contains(&current) {
			break;
		}
	}
}
