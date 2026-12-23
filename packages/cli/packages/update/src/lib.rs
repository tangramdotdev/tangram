use {
	std::{
		collections::{BTreeMap, BTreeSet},
		path::{Path, PathBuf},
	},
	tangram_cli_core::{
		Cli,
		print::{Cell, Row, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Update a lock.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub checkin: tangram_cli_checkin::Options,

	#[usage(flatten)]
	pub columns: Columns,

	#[usage(default = ".")]
	pub path: PathBuf,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(num_args = 1..)]
	pub updates: Option<Vec<tg::specifier::Pattern>>,
}

tangram_cli_core::columns!(new, old, pattern, referrer);

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Dependency {
	pub pattern: tg::specifier::Pattern,
	pub referrer: tg::Name,
}

#[derive(Clone, Debug, serde::Serialize)]
struct Update {
	new: Option<tg::Specifier>,
	old: Option<tg::Specifier>,
	pattern: tg::specifier::Pattern,
	referrer: tg::Name,
}

pub async fn find_root(path: PathBuf) -> tg::Result<PathBuf> {
	let output = tokio::task::spawn_blocking(move || {
		let mut output = None;
		for ancestor in path.ancestors() {
			if ancestor.as_os_str().is_empty() {
				continue;
			}
			let metadata = std::fs::symlink_metadata(ancestor).map_err(
				|error| tg::error!(!error, path = %path.display(), "failed to get the metadata"),
			)?;
			if metadata.is_dir()
				&& tg::module::try_get_root_module_file_name_sync(ancestor)?.is_some()
			{
				output.replace(ancestor.to_owned());
			}
		}
		let output = output.unwrap_or(path);
		Ok::<_, tg::Error>(output)
	})
	.await
	.map_err(|error| tg::error!(!error, "the checkin root task panicked"))??;
	Ok(output)
}

#[must_use]
pub fn normalize_root(path: PathBuf) -> PathBuf {
	let output = tangram_util::path::normalize(path);
	if output.as_os_str().is_empty() {
		PathBuf::from(".")
	} else {
		output
	}
}

pub async fn try_read_lock(path: PathBuf) -> tg::Result<Option<tg::graph::data::Leaf>> {
	tokio::task::spawn_blocking(move || {
		let contents = if path.is_dir() {
			let lockfile_path = path.join(tg::module::LOCKFILE_FILE_NAME);
			try_read_lockfile(&lockfile_path)?
		} else if std::fs::metadata(&path).is_ok_and(|metadata| metadata.is_file()) {
			// Read the lockfile, which only a file whose name is a module's has.
			let contents = match tg::module::lockfile_path_for_module(&path) {
				Some(lockfile_path) => try_read_lockfile(&lockfile_path)?,
				None => None,
			};
			if contents.is_some() {
				contents
			} else {
				// Fall back to xattr.
				tg::file::xattrs::read_lock(&path).ok().flatten()
			}
		} else {
			None
		};

		// Return early if no contents found.
		let Some(contents) = contents else {
			return Ok(None);
		};

		// Deserialize the lock.
		let lock = serde_json::from_slice::<tg::graph::data::Leaf>(&contents).map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to deserialize the lock"),
		)?;

		Ok(Some(lock))
	})
	.await
	.map_err(|error| tg::error!(!error, "the lockfile task panicked"))?
}

#[must_use]
pub fn format_referrer(referrer: &tg::Name) -> String {
	let root = referrer
		.custom
		.clone()
		.or_else(|| referrer.tag.as_ref().map(ToString::to_string))
		.or_else(|| referrer.id.as_ref().map(ToString::to_string))
		.unwrap_or_default();
	let Some(path) = &referrer.path else {
		return root;
	};
	PathBuf::from(root).join(path).display().to_string()
}

#[must_use]
pub fn dependencies(
	lock: &tg::graph::data::Leaf,
	root: &Path,
) -> BTreeMap<Dependency, tg::Specifier> {
	let root = tg::Name {
		path: Some(root.to_owned()),
		..Default::default()
	};
	let mut stack = vec![(0, root)];
	let mut visited = vec![false; lock.nodes.len()];
	let mut dependencies = BTreeMap::new();
	while let Some((index, referrer)) = stack.pop() {
		let Some(node) = lock.nodes.get(index) else {
			continue;
		};
		if std::mem::replace(&mut visited[index], true) {
			continue;
		}
		match node {
			tg::graph::data::Node::Directory(directory) => {
				for (entry, child) in flatten_directory(directory, &lock.nodes) {
					let path = referrer
						.path
						.as_deref()
						.unwrap_or(Path::new(""))
						.join(entry);
					let name = tg::Name {
						path: Some(tangram_util::path::normalize(path)),
						..referrer.clone()
					};
					stack.push((child, name));
				}
			},
			tg::graph::data::Node::File(file) => {
				for (reference, dependency) in &file.dependencies {
					let Some(dependency) = dependency else {
						continue;
					};
					if let Some(tg::graph::data::Edge::Index(child)) = dependency.node() {
						let mut name = tg::Name::from(dependency.options.clone());
						name.inherit(&referrer);
						stack.push((*child, name));
					}

					// Record the tag on the import independently of the name inherited by its target.
					let (tg::reference::Node::Specifier(pattern), Some(tag)) =
						(reference.node(), dependency.tag())
					else {
						continue;
					};
					let key = Dependency {
						pattern: pattern.clone(),
						referrer: referrer.clone(),
					};
					dependencies.insert(key, tag.clone());
				}
			},
			tg::graph::data::Node::Symlink(symlink) => {
				if let Some(tg::graph::data::Edge::Index(child)) = &symlink.artifact {
					stack.push((*child, tg::Name::default()));
				}
			},
		}
	}

	dependencies
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.columns.apply(&mut args.print)?;

	let client = cli.client().await?;

	// Canonicalize the path's parent.
	let path = tangram_util::fs::canonicalize_parent(&args.path)
		.await
		.map_err(|error| tg::error!(!error, "failed to canonicalize the path"))?;

	// Get the old lockfile.
	let root = if args.checkin.root {
		args.path.clone()
	} else {
		find_root(args.path.clone())
			.await
			.map_err(|error| tg::error!(!error, "failed to find the root"))?
	};
	let root = normalize_root(root);
	let old_lock = try_read_lock(root.clone())
		.await
		.map_err(|error| tg::error!(!error, "failed to read lockfile"))?;

	// Get the updates.
	let updates = args.updates.unwrap_or_else(|| vec!["*".parse().unwrap()]);

	// Check in.
	let arg = tg::checkin::Arg {
		options: args.checkin.to_options(),
		path: path.clone(),
		updates,
	};
	let stream = client
		.checkin(arg)
		.await
		.map_err(|error| tg::error!(!error, path = %path.display(), "failed to check in"))?;
	cli.render_progress_stream(stream).await?;

	// Get the new lockfile.
	let new_lock = try_read_lock(root.clone())
		.await
		.map_err(|error| tg::error!(!error, "failed to read lockfile"))?;

	// Print the updates.
	let updates = create_updates(old_lock.as_ref(), new_lock.as_ref(), &root);
	let selected = args.print.selection.is_explicit();
	cli.print_table(updates.as_slice(), args.print, |items| {
		Ok(render(items, selected))
	})
	.await?;

	Ok(())
}

fn render(updates: &[Update], selected: bool) -> Table {
	if updates.is_empty() {
		return Table::default();
	}

	if selected {
		let mut table = Table::new(["New", "Old", "Pattern", "Referrer"]);
		for update in updates {
			table.push(Row::new([
				update.new.as_ref().map_or_else(Cell::empty, Cell::text),
				update.old.as_ref().map_or_else(Cell::empty, Cell::text),
				Cell::text(&update.pattern),
				Cell::muted(format_referrer(&update.referrer)),
			]));
		}

		return table;
	}

	let mut table = Table::new(["Change", "From", "To", "Required by"]);
	for update in updates {
		let change = match (&update.old, &update.new) {
			(None, None) => continue,
			(None, Some(_)) => Cell::success("+ added"),
			(Some(_), None) => Cell::error("- removed"),
			(Some(_), Some(_)) => Cell::info("↑ updated"),
		};
		table.push(Row::new([
			change,
			update.old.as_ref().map_or_else(Cell::empty, Cell::text),
			update.new.as_ref().map_or_else(Cell::empty, Cell::text),
			Cell::muted(format_referrer(&update.referrer)),
		]));
	}

	table
}

fn try_read_lockfile(path: &Path) -> tg::Result<Option<Vec<u8>>> {
	match std::fs::read(path) {
		Ok(contents) => Ok(Some(contents)),
		Err(error)
			if matches!(
				error.kind(),
				std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
			) =>
		{
			Ok(None)
		},
		Err(error) => {
			Err(tg::error!(!error, path = %path.display(), "failed to read the lockfile"))
		},
	}
}

fn create_updates(
	old: Option<&tg::graph::data::Leaf>,
	new: Option<&tg::graph::data::Leaf>,
	root: &Path,
) -> Vec<Update> {
	let old = old.map_or_default(|lock| dependencies(lock, root));
	let new = new.map_or_default(|lock| dependencies(lock, root));
	let keys = old.keys().chain(new.keys()).collect::<BTreeSet<_>>();
	let mut updates = Vec::new();
	for key in keys {
		let old = old.get(key);
		let new = new.get(key);
		if old != new {
			updates.push(Update {
				new: new.cloned(),
				old: old.cloned(),
				pattern: key.pattern.clone(),
				referrer: key.referrer.clone(),
			});
		}
	}

	updates
}

fn flatten_directory(
	directory: &tg::graph::data::Directory,
	nodes: &[tg::graph::data::Node],
) -> BTreeMap<String, usize> {
	match directory {
		tg::graph::data::Directory::Leaf(leaf) => leaf
			.entries
			.iter()
			.filter_map(|(name, edge)| {
				let target_index = edge.try_unwrap_index_ref().ok()?;
				Some((name.clone(), *target_index))
			})
			.collect(),
		tg::graph::data::Directory::Branch(branch) => branch
			.children
			.iter()
			.filter_map(|child| {
				let target_index = child.directory.try_unwrap_index_ref().ok()?;
				let node = nodes.get(*target_index)?;
				let child_directory = node.try_unwrap_directory_ref().ok()?;
				Some(flatten_directory(child_directory, nodes))
			})
			.fold(BTreeMap::new(), |mut acc, entries| {
				acc.extend(entries);
				acc
			}),
	}
}

#[cfg(test)]
mod tests {
	use {super::create_updates, std::path::Path, tangram_client::prelude::*};

	#[test]
	fn routing_does_not_change_the_referrer() {
		let lock = |query: &str| {
			let dependency = format!("1?path=child.tg.ts{query}");
			let value = serde_json::json!({
				"nodes": [
					{"kind": "file", "dependencies": {"./child.tg.ts": dependency}},
					{"kind": "file", "dependencies": {"dep/^1": "?tag=dep/1.0.0"}}
				]
			});
			serde_json::from_value::<tg::graph::data::Leaf>(value).unwrap()
		};
		let old = lock("");
		let id = tg::directory::Id::new(b"root");
		let new = lock(&format!("&location=local&ancestors[0]={id}"));
		let root = Path::new("tangram.ts");
		assert_eq!(create_updates(None, Some(&old), root).len(), 1);
		assert!(create_updates(Some(&old), Some(&new), root).is_empty());
	}
}
