use {
	std::{
		collections::{BTreeMap, BTreeSet, HashMap},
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

	#[usage(default = ".")]
	pub path: PathBuf,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(flatten)]
	pub selection: Columns,

	#[usage(num_args = 1..)]
	pub updates: Option<Vec<tg::specifier::Pattern>>,
}

tangram_cli_core::columns!(new, old, pattern);

#[derive(Clone, Debug)]
struct Graph {
	nodes: Vec<Node>,
}

#[derive(Clone, Debug)]
struct Node {
	edges: Vec<(Option<tg::specifier::Pattern>, Edge)>,
	options: tg::referent::Options,
	path: Vec<usize>,
}

#[derive(Clone, Debug)]
enum Edge {
	Node(usize),
	Tag(tg::Specifier),
}

#[derive(Clone, Debug, serde::Serialize)]
struct Update {
	pattern: tg::Referent<tg::specifier::Pattern>,
	old: Option<tg::Specifier>,
	new: Option<tg::Specifier>,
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

pub fn directory_entry_options(
	parent: &tg::referent::Options,
	name: impl AsRef<Path>,
) -> tg::referent::Options {
	let name = name.as_ref();
	let path = parent.path.as_ref().map_or_else(
		|| name.to_owned(),
		|path| tangram_util::path::normalize(path.join(name)),
	);
	tg::referent::Options {
		path: Some(path),
		..parent.clone()
	}
}

#[must_use]
pub fn flatten_directory(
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

pub fn format_referrer<T>(referrer: &tg::Referent<T>) -> String {
	let tg::referent::Options {
		id,
		location: _,
		name,
		path,
		store,
		tag,
	} = referrer.options();
	let mut name = name
		.clone()
		.or_else(|| store.as_ref().map(tg::artifact::Id::to_string))
		.or_else(|| tag.as_ref().map(ToString::to_string))
		.unwrap_or_default();
	if let Some(path) = path {
		name = PathBuf::from(name).join(path).to_str().unwrap().to_owned();
	} else if let Some(id) = id {
		name = id.to_string();
	}
	name
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

	args.print.validate_table()?;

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
	cli.print_table(updates.as_slice(), args.print, |items| Ok(render(items)))
		.await?;

	Ok(())
}

fn render(updates: &[Update]) -> Table {
	if updates.is_empty() {
		return Table::default();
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
			Cell::muted(format_referrer(&update.pattern)),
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
	let old_deps =
		old.map_or_default(|lock| graph_dependencies(&create_graph(lock, root.to_owned())));
	let new_deps =
		new.map_or_default(|lock| graph_dependencies(&create_graph(lock, root.to_owned())));
	let all_patterns: BTreeSet<_> = old_deps
		.keys()
		.cloned()
		.chain(new_deps.keys().cloned())
		.collect();
	let mut updates = Vec::new();
	for pattern in all_patterns {
		let old = old_deps.get(&pattern).cloned();
		let new = new_deps.get(&pattern).cloned();
		if old != new {
			updates.push(Update { pattern, old, new });
		}
	}
	updates
}

fn create_graph(lock: &tg::graph::data::Leaf, path: PathBuf) -> Graph {
	let mut nodes = vec![None; lock.nodes.len()];
	let mut stack = vec![(0, tg::referent::Options::with_path(path), Vec::new())];
	while let Some((index, options, path)) = stack.pop() {
		if nodes[index].is_some() {
			continue;
		}
		let mut node = Node {
			edges: Vec::new(),
			options,
			path,
		};
		match &lock.nodes[index] {
			tg::graph::data::Node::Directory(directory) => {
				let entries = flatten_directory(directory, &lock.nodes);
				for (name, child) in entries {
					let child_options = directory_entry_options(&node.options, &name);
					let mut path = node.path.clone();
					path.push(index);
					node.edges.push((None, Edge::Node(child)));
					stack.push((child, child_options, path));
				}
			},
			tg::graph::data::Node::File(file) => {
				for (reference, dependency) in &file.dependencies {
					let pattern = reference
						.node()
						.try_unwrap_specifier_ref()
						.ok()
						.and_then(|pattern| pattern.to_string().parse().ok());
					let Some(dependency) = dependency else {
						continue;
					};
					match (dependency.node(), dependency.tag()) {
						(Some(tg::graph::data::Edge::Index(target_index)), _) => {
							let reference = reference
								.node()
								.try_unwrap_specifier_ref()
								.ok()
								.and_then(|pattern| pattern.to_string().parse().ok());
							node.edges.push((reference, Edge::Node(*target_index)));
							let mut child_options = dependency.options.clone();
							let mut path = node.path.clone();
							path.push(index);
							child_options.inherit(&node.options);
							stack.push((*target_index, child_options, path));
						},
						(_, Some(tag)) => node.edges.push((pattern, Edge::Tag(tag.clone()))),
						_ => (),
					}
				}
			},
			tg::graph::data::Node::Symlink(symlink) => {
				let Some(tg::graph::data::Edge::Index(target_index)) = &symlink.artifact else {
					continue;
				};
				node.edges.push((None, Edge::Node(*target_index)));
				let child_options = tg::referent::Options::default();
				let mut path = node.path.clone();
				path.push(index);
				stack.push((*target_index, child_options, path));
			},
		}
		nodes[index].replace(node);
	}

	let nodes = nodes.into_iter().map(Option::unwrap).collect::<Vec<_>>();
	Graph { nodes }
}

fn graph_dependencies(
	graph: &Graph,
) -> HashMap<tg::Referent<tg::specifier::Pattern>, tg::Specifier> {
	graph
		.nodes
		.iter()
		.flat_map(|node| {
			node.edges.iter().filter_map(|(pattern, edge)| {
				let options = node.options.clone();
				let pattern = pattern.clone()?;
				let tag = match edge {
					Edge::Node(index) => graph.nodes[*index].options.tag.clone()?,
					Edge::Tag(tag) => tag.clone(),
				};
				let key = tg::Referent::new(pattern, options);
				Some((key, tag))
			})
		})
		.collect()
}
