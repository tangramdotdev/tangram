use {
	std::{collections::BTreeSet, os::unix::fs::MetadataExt as _, path::Path},
	tangram_server_checkin_core::{Graph, Variant},
};

/// How a path on disk differs from what the graph recorded for it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PathChange {
	/// The path's metadata changed.
	Modified,

	/// The path no longer exists.
	Removed,

	/// The path is now a different file system object.
	Replaced,

	/// The path's metadata equals the metadata that the graph recorded.
	Unchanged,
}

/// Determine how a path on disk differs from what the graph recorded for it. A path that the graph does not have is unchanged if it does not exist.
#[must_use]
pub fn path_change(graph: &Graph, path: &Path) -> PathChange {
	let graph_index = graph.paths.get(path);
	let graph_metadata = graph_index.and_then(|index| {
		graph
			.nodes
			.get(index)
			.and_then(|node| node.path_metadata.as_ref())
	});
	let path_metadata = std::fs::symlink_metadata(path);
	match (graph_metadata, path_metadata) {
		(Some(graph_metadata), Ok(path_metadata)) => {
			if metadata_equal(graph_metadata, &path_metadata) {
				PathChange::Unchanged
			} else if graph_metadata.dev() != path_metadata.dev()
				|| graph_metadata.ino() != path_metadata.ino()
				|| graph_metadata.file_type() != path_metadata.file_type()
			{
				PathChange::Replaced
			} else {
				PathChange::Modified
			}
		},
		(None, Ok(_)) => PathChange::Replaced,
		(graph_metadata, Err(error))
			if matches!(
				error.kind(),
				std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
			) =>
		{
			if graph_metadata.is_none() && graph_index.is_none() {
				PathChange::Unchanged
			} else {
				PathChange::Removed
			}
		},
		(_, Err(_)) => PathChange::Modified,
	}
}

/// Determine if the metadata of a path on disk equals the metadata that the graph recorded for it. A path that the graph does not have is unchanged if it does not exist.
#[must_use]
pub fn path_unchanged(graph: &Graph, path: &Path) -> bool {
	path_change(graph, path) == PathChange::Unchanged
}

/// Determine if the entries of a directory on disk that are not ignored are the entries that the graph recorded for it.
#[must_use]
pub fn directory_unchanged(
	graph: &Graph,
	path: &Path,
	root: &Path,
	ignore: bool,
	store_path: Option<&Path>,
) -> bool {
	let mut ignorer = if ignore {
		let Ok(ignorer) = crate::create_ignorer() else {
			return false;
		};
		Some(ignorer)
	} else {
		None
	};
	directory_unchanged_with_ignorer(graph, path, root, ignorer.as_mut(), store_path)
}

#[must_use]
pub fn directory_unchanged_with_ignorer(
	graph: &Graph,
	path: &Path,
	root: &Path,
	mut ignorer: Option<&mut tangram_ignore::Ignorer>,
	store_path: Option<&Path>,
) -> bool {
	let Some(index) = graph.paths.get(path) else {
		return false;
	};
	let Some(node) = graph.nodes.get(index) else {
		return false;
	};
	let Variant::Directory(directory) = &node.variant else {
		return false;
	};
	let Ok(read_dir) = std::fs::read_dir(path) else {
		return false;
	};
	let mut disk_entries = BTreeSet::new();
	for entry in read_dir {
		let Ok(entry) = entry else {
			return false;
		};
		let entry_path = entry.path();
		let is_store = store_path.is_some_and(|store_path| entry_path.starts_with(store_path));
		if !is_store && let Some(ignorer) = ignorer.as_deref_mut() {
			let Ok(metadata) = std::fs::symlink_metadata(&entry_path) else {
				return false;
			};
			let ignore_root = entry_path.starts_with(root).then_some(root);
			let Ok(ignored) = ignorer.matches(ignore_root, &entry_path, Some(metadata.is_dir()))
			else {
				return false;
			};
			if ignored {
				continue;
			}
		}
		let Ok(name) = entry.file_name().into_string() else {
			return false;
		};
		disk_entries.insert(name);
	}
	if disk_entries.len() != directory.entries.len() {
		return false;
	}
	disk_entries
		.iter()
		.all(|name| directory.entries.contains_key(name))
}

fn metadata_equal(left: &std::fs::Metadata, right: &std::fs::Metadata) -> bool {
	left.ctime() == right.ctime()
		&& left.ctime_nsec() == right.ctime_nsec()
		&& left.dev() == right.dev()
		&& left.gid() == right.gid()
		&& left.ino() == right.ino()
		&& left.len() == right.len()
		&& left.mode() == right.mode()
		&& left.mtime() == right.mtime()
		&& left.mtime_nsec() == right.mtime_nsec()
		&& left.nlink() == right.nlink()
		&& left.rdev() == right.rdev()
		&& left.uid() == right.uid()
}
