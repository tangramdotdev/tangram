use {
	globset::{Candidate, GlobBuilder, GlobSet, GlobSetBuilder},
	std::{
		collections::HashMap,
		ffi::OsString,
		path::{Path, PathBuf},
	},
};

#[cfg(test)]
mod tests;

#[derive(Debug, derive_more::Display, derive_more::Error, derive_more::From)]
pub enum Error {
	Glob(globset::Error),
	Io(std::io::Error),
	#[display("invalid path")]
	Path,
}

#[derive(Debug)]
pub struct Ignorer {
	file_names: Vec<OsString>,
	global: Option<File>,

	// The root node, which is read when it is first needed.
	root: Option<Node>,
}

#[derive(Debug)]
struct Node {
	children: HashMap<OsString, Node, fnv::FnvBuildHasher>,
	files: Vec<File>,
}

#[derive(Debug)]
struct File {
	glob_set: GlobSet,
	patterns: Vec<Pattern>,
}

#[derive(Debug)]
struct Pattern {
	negated: bool,
	#[expect(dead_code)]
	string: String,
	trailing_slash: bool,
}

impl Ignorer {
	pub fn new(file_names: Vec<OsString>, global: Option<&str>) -> Result<Self, Error> {
		let root = None;
		let global = if let Some(global) = global {
			Some(Self::file_with_contents(global)?)
		} else {
			None
		};
		Ok(Self {
			file_names,
			global,
			root,
		})
	}

	pub fn invalidate(&mut self, dir: &Path) -> Result<(), Error> {
		let Ok(relative) = dir.strip_prefix("/") else {
			return Err(Error::Path);
		};
		let mut components = relative.components().peekable();
		if components.peek().is_none() {
			self.root = None;
			return Ok(());
		}
		let Some(mut node) = self.root.as_mut() else {
			return Ok(());
		};
		while let Some(component) = components.next() {
			let std::path::Component::Normal(name) = component else {
				return Err(Error::Path);
			};
			if components.peek().is_none() {
				node.children.remove(name);
				return Ok(());
			}
			let Some(child) = node.children.get_mut(name) else {
				return Ok(());
			};
			node = child;
		}

		Ok(())
	}

	pub fn matches_within(
		&mut self,
		root: Option<&Path>,
		path: &Path,
		is_directory: Option<bool>,
	) -> Result<bool, Error> {
		if let Some(root) = root
			&& path.starts_with(root)
		{
			let mut ancestors = path
				.ancestors()
				.skip(1)
				.take_while(|ancestor| *ancestor != root)
				.collect::<Vec<_>>();
			ancestors.reverse();
			for ancestor in ancestors {
				if self.matches(Some(root), ancestor, Some(true))? {
					return Ok(true);
				}
			}
		}

		self.matches(root, path, is_directory)
	}

	pub fn matches(
		&mut self,
		root: Option<&Path>,
		path: &Path,
		is_directory: Option<bool>,
	) -> Result<bool, Error> {
		// Check if the path is a directory if necessary.
		let is_directory = if let Some(is_directory) = is_directory {
			is_directory
		} else {
			std::fs::symlink_metadata(path)?.is_dir()
		};
		self.matches_with(root, path, is_directory, &mut read_file)
	}

	/// Determine whether a path is ignored, reading the ignore files with a function that gets the contents of a file, or none if it does not exist.
	pub fn matches_with(
		&mut self,
		root: Option<&Path>,
		path: &Path,
		is_directory: bool,
		read: &mut dyn FnMut(&Path) -> std::io::Result<Option<String>>,
	) -> Result<bool, Error> {
		// Split the path into components.
		let components = path
			.strip_prefix("/")
			.map_err(|_| Error::Path)?
			.components()
			.map(|component| match component {
				std::path::Component::Normal(name) => Ok(name),
				_ => Err(Error::Path),
			})
			.collect::<Result<Vec<_>, _>>()?;

		// Get or create the parent nodes.
		if self.root.is_none() {
			let node = Self::node_with_path_and_file_names(Path::new("/"), &self.file_names, read)?;
			self.root = Some(node);
		}
		let mut path = PathBuf::from("/");
		let mut current = self.root.as_mut().unwrap();
		for (index, name) in components.iter().enumerate() {
			path.push(name);
			if index + 1 == components.len() {
				break;
			}
			if !current.children.contains_key(*name) {
				let child = Self::node_with_path_and_file_names(&path, &self.file_names, read)?;
				current.children.insert((*name).to_owned(), child);
			}
			current = current.children.get_mut(*name).unwrap();
		}

		// Collect the parent nodes.
		let root_node = self.root.as_ref().unwrap();
		let mut nodes = vec![root_node];
		let mut current = root_node;
		for name in components.iter().take(components.len().saturating_sub(1)) {
			current = current.children.get(*name).unwrap();
			nodes.push(current);
		}

		// Match.
		let mut matches = Vec::new();
		for (node, node_path) in std::iter::zip(nodes.into_iter().rev(), path.ancestors().skip(1)) {
			// If this node's path is not within the root, then break.
			if let Some(root) = root
				&& !node_path.starts_with(root)
			{
				break;
			}
			let candidate = Candidate::new(path.strip_prefix(node_path).unwrap());
			let files = &node.files;
			for file in files {
				file.glob_set
					.matches_candidate_into(&candidate, &mut matches);
				if let Some(index) = matches.last() {
					let pattern = file.patterns.get(*index).unwrap();
					if !pattern.trailing_slash || is_directory {
						return Ok(!pattern.negated);
					}
				}
			}
		}
		if let Some(global) = &self.global {
			let candidate = Candidate::new(path.strip_prefix("/").unwrap());
			global
				.glob_set
				.matches_candidate_into(&candidate, &mut matches);
			if let Some(index) = matches.last() {
				let pattern = global.patterns.get(*index).unwrap();
				if !pattern.trailing_slash || is_directory {
					return Ok(!pattern.negated);
				}
			}
		}

		Ok(false)
	}

	fn node_with_path_and_file_names(
		path: &Path,
		file_names: &[OsString],
		read: &mut dyn FnMut(&Path) -> std::io::Result<Option<String>>,
	) -> Result<Node, Error> {
		let mut files = Vec::new();
		for name in file_names {
			let Some(contents) = read(&path.join(name))? else {
				continue;
			};
			let file = Self::file_with_contents(&contents)?;
			files.push(file);
		}
		let node = Node {
			children: HashMap::default(),
			files,
		};
		Ok(node)
	}

	fn file_with_contents(contents: &str) -> Result<File, Error> {
		// Create the patterns and glob set builder.
		let mut patterns = Vec::new();
		let mut glob_set = GlobSetBuilder::new();

		// Handle each line.
		for mut line in contents.lines() {
			// Skip commented lines.
			if line.starts_with('#') {
				continue;
			}

			// Trim the end.
			if !line.ends_with("\\ ") {
				line = line.trim_end();
			}

			// Skip empty lines.
			if line.is_empty() {
				continue;
			}

			// Create the glob. This code is derived from here: <https://github.com/BurntSushi/ripgrep/blob/79cbe89deb1151e703f4d91b19af9cdcc128b765/crates/ignore/src/gitignore.rs#L436>.
			let mut absolute = false;
			let mut negated = false;
			let mut trailing_slash = false;
			if line.starts_with("\\!") || line.starts_with("\\#") {
				line = &line[1..];
				absolute = line.chars().nth(0) == Some('/');
			} else {
				if line.starts_with('!') {
					negated = true;
					line = &line[1..];
				}
				if line.starts_with('/') {
					line = &line[1..];
					absolute = true;
				}
			}
			if line.as_bytes().last() == Some(&b'/') {
				trailing_slash = true;
				line = &line[..line.len() - 1];
				if line.as_bytes().last() == Some(&b'\\') {
					line = &line[..line.len() - 1];
				}
			}
			let mut string = line.to_owned();
			if !absolute && !line.chars().any(|c| c == '/') && !string.starts_with("**/") {
				string = format!("**/{string}");
			}
			if string.ends_with("/**") {
				string = format!("{string}/*");
			}
			let glob = GlobBuilder::new(&string)
				.literal_separator(true)
				.case_insensitive(false)
				.backslash_escape(true)
				.build()?;

			// Add the glob to the glob set.
			glob_set.add(glob);

			// Add the pattern.
			let pattern = Pattern {
				negated,
				string,
				trailing_slash,
			};
			patterns.push(pattern);
		}

		// Build the glob set.
		let glob_set = glob_set.build()?;

		Ok(File { glob_set, patterns })
	}
}

// Read a file, or get none if it does not exist.
fn read_file(path: &Path) -> std::io::Result<Option<String>> {
	match std::fs::read_to_string(path) {
		Ok(contents) => Ok(Some(contents)),
		Err(error)
			if matches!(
				error.kind(),
				std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
			) =>
		{
			Ok(None)
		},
		Err(error) => Err(error),
	}
}
