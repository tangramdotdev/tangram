use {
	num::ToPrimitive as _, std::os::unix::fs::PermissionsExt as _, tangram_cli_core::Cli,
	tangram_client::prelude::*, tangram_futures::stream::Ext as _, usage_rs as usage,
};

/// Remove unused checkouts, objects, processes, and sandboxes.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub fields: Fields,

	#[usage(long, short)]
	force: bool,

	#[usage(flatten)]
	print: tangram_cli_core::print::Options,
}

tangram_cli_core::fields!(
	cached_responses,
	checkout_bytes,
	checkout_files,
	checkouts,
	object_bytes,
	objects,
	processes,
	sandboxes,
	unfinished_cutoff
);

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.fields.apply(&mut args.print)?;

	if args.force {
		run_force(cli).await?;
		return Ok(());
	}

	let client = cli.client().await?;

	// Index.
	let arg = tg::index::Arg {
		database: true,
		..Default::default()
	};
	let stream = client
		.index(arg)
		.await
		.map_err(|error| tg::error!(!error, "failed to index"))?;
	cli.render_progress_stream(stream).await?;

	// Clean.
	let stream = client
		.clean()
		.await
		.map_err(|error| tg::error!(!error, "failed to clean"))?;
	let output = cli.render_progress_stream(stream).await?;
	let unfinished_cutoff = output.unfinished_cutoff;
	cli.print_record(&output, args.print).await?;

	// Print the time after which the clean kept every item because processes are running.
	if let Some(cutoff) = unfinished_cutoff {
		let cutoff = jiff::Timestamp::from_second(cutoff)
			.map_or_else(|_| cutoff.to_string(), |cutoff| cutoff.to_string());
		let message =
			format!("kept the items touched after {cutoff} because processes are running");
		cli.print_info_message(&message);
	}

	Ok(())
}

pub async fn run_force(cli: &mut Cli) -> tg::Result<()> {
	cli.require_server_directory()?;
	let path = cli.server_directory_path()?;
	let store_path = path.join("store");

	// Stop the server if it is running, sending SIGKILL if it does not exit after SIGTERM, and fail without removing anything if the stop is refused or fails.
	cli.force_stop_server()
		.await
		.map_err(|error| tg::error!(!error, "failed to stop the server before cleaning"))?;

	if !path.exists() {
		return Ok(());
	}

	// Hold the lock until the deletion ends, so that no server starts in the directory while it is being removed.
	let lock = cli
		.lock_server_directory()
		.await
		.map_err(|error| tg::error!(!error, "failed to lock the directory before cleaning"))?;

	// Force unmount the VFS store path if it is mounted.
	force_unmount_vfs(&store_path).await;

	// Resolve the progress configuration.
	let progress_config = cli
		.config
		.as_ref()
		.and_then(|config| config.progress)
		.unwrap_or_default();
	let interval = progress_config
		.interval
		.unwrap_or_else(|| tg::progress::Config::default().interval);

	// Create the progress handle.
	let progress = tg::progress::Handle::<()>::new();

	// Spawn the blocking task to clean the directory.
	let progress_ = progress.clone();
	let task = tokio::task::spawn_blocking(move || {
		progress_.start(
			"cleaning".to_owned(),
			"cleaning".to_owned(),
			tg::progress::IndicatorFormat::Normal,
			Some(0),
			None,
		);

		// Collect the paths to remove, except the directory of installed executables, which the standalone installer creates in the default directory, and which may hold the executable that is running.
		let root = path;
		let bin = root.join("bin");
		let preserved = bin.exists();
		let lock_path = root.join("lock");
		let mut paths = Vec::new();
		let mut stack = vec![root.clone()];
		while let Some(path) = stack.pop() {
			let metadata = match std::fs::symlink_metadata(&path) {
				Ok(metadata) => metadata,

				// Skip a file that another process removed, such as a log file that a starting server rotated.
				Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
					continue;
				},

				Err(error) => {
					return Err(tg::error!(!error, "failed to get the metadata"));
				},
			};
			if !metadata.is_symlink() {
				let mut perms = metadata.permissions();
				#[cfg(unix)]
				{
					if metadata.is_dir() {
						let mode = perms.mode();
						perms.set_mode(mode | 0o700);
						std::fs::set_permissions(&path, perms)
							.map_err(|error| tg::error!(!error, "failed to set the permissions"))?;
					}
				}
				#[cfg(not(unix))]
				{
					perms.set_readonly(false);
					std::fs::set_permissions(&path, perms)
						.map_err(|error| tg::error!(!error, "failed to set the permissions"))?;
				}
			}
			if metadata.is_dir() {
				let entries = std::fs::read_dir(&path)
					.map_err(|error| tg::error!(!error, "failed to read the directory"))?;
				for entry in entries {
					let entry = entry
						.map_err(|error| tg::error!(!error, "failed to read the directory"))?;
					if entry.path() == bin || entry.path() == lock_path {
						continue;
					}
					stack.push(entry.path());
				}
			}
			paths.push((path, metadata));
			progress_.increment("cleaning", 1);
		}

		// Remove the lock file last, just before the directory itself.
		let metadata = lock
			.metadata()
			.map_err(|error| tg::error!(!error, "failed to get the metadata"))?;
		paths.insert(1, (lock_path, metadata));
		progress_.finish("cleaning");

		progress_.start(
			"cleaning".to_owned(),
			"cleaning".to_owned(),
			tg::progress::IndicatorFormat::Normal,
			Some(0),
			Some(paths.len().to_u64().unwrap()),
		);
		for (path, metadata) in paths.into_iter().rev() {
			// Keep the directory itself if it holds the installed executables.
			if path == root && preserved {
				progress_.increment("cleaning", 1);
				continue;
			}
			if metadata.is_dir() {
				match std::fs::remove_dir(&path) {
					Ok(()) => {},

					// Keep the empty directory if it is a mount point, such as a container volume, which cannot be removed.
					Err(error)
						if path == root && error.kind() == std::io::ErrorKind::ResourceBusy => {},

					// Keep a directory in which another process created a file after the listing, such as a server that is waiting for the lock.
					Err(error) if error.kind() == std::io::ErrorKind::DirectoryNotEmpty => {},

					Err(error) => {
						return Err(tg::error!(!error, "failed to remove the directory"));
					},
				}
			} else {
				match std::fs::remove_file(&path) {
					Ok(()) => {},
					Err(error) if error.kind() == std::io::ErrorKind::NotFound => {},
					Err(error) => {
						return Err(tg::error!(!error, "failed to remove the file"));
					},
				}
			}
			progress_.increment("cleaning", 1);
		}
		progress_.finish("cleaning");

		// Release the lock.
		drop(lock);

		Ok::<_, tg::Error>(())
	});
	let progress_ = progress.clone();
	let task = tokio::spawn(async move {
		match task.await {
			Ok(Ok(())) => {
				progress_.output(());
			},
			Ok(Err(error)) => {
				progress_.error(error);
			},
			Err(error) => {
				progress_.error(tg::error!(!error, "the clean task panicked"));
			},
		}
	});

	// Render the progress stream.
	cli.render_progress_stream(progress.stream(interval).attach(task))
		.await?;

	Ok(())
}

async fn force_unmount_vfs(path: &std::path::Path) {
	#[cfg(target_os = "linux")]
	{
		tokio::process::Command::new("fusermount3")
			.args(["-u", "-z"])
			.arg(path)
			.stdin(std::process::Stdio::null())
			.stdout(std::process::Stdio::null())
			.stderr(std::process::Stdio::null())
			.status()
			.await
			.ok();
	}
	#[cfg(target_os = "macos")]
	{
		tokio::process::Command::new("umount")
			.arg("-f")
			.arg(path)
			.stdin(std::process::Stdio::null())
			.stdout(std::process::Stdio::null())
			.stderr(std::process::Stdio::null())
			.status()
			.await
			.ok();
	}
}
