use {
	crate::{Kind, util},
	std::collections::BTreeMap,
	tangram_cli_core::Cli,
	tangram_client::prelude::*,
};

pub(super) const KEY: &str = "TANGRAM_ENVIRONMENT_STATE";

pub(super) type Environment = BTreeMap<String, String>;

#[derive(Default, serde::Deserialize, serde::Serialize)]
pub(crate) struct State {
	pub directories: Vec<Entry>,
	layers: Vec<Layer>,
}

#[derive(serde::Deserialize, serde::Serialize)]
struct Layer {
	changes: BTreeMap<String, Change>,
	entry: Entry,
}

#[derive(serde::Deserialize, serde::Serialize)]
pub(super) struct Change {
	pub current: Option<String>,
	pub previous: Option<String>,
}

#[derive(Clone, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub(crate) struct Entry {
	pub directory: bool,
	pub no_inherit: bool,
	pub protected: bool,
	pub reference: tg::Reference,
}

pub(crate) fn normalize(mut reference: tg::Reference) -> tg::Result<tg::Reference> {
	if let tg::reference::Node::Path(path) = reference.node() {
		let path = std::fs::canonicalize(path)
			.or_else(|_| std::path::absolute(path))
			.map_err(|error| tg::error!(!error, "failed to resolve the environment path"))?;
		reference.set_node(tg::reference::Node::Path(path));
	}
	Ok(reference)
}

impl State {
	pub fn load() -> tg::Result<Self> {
		let Some(path) = std::env::var_os(KEY) else {
			return Ok(Self::default());
		};
		let state = util::load_state(path)?.unwrap_or_default();
		Ok(state)
	}

	pub fn entries(&self) -> Vec<Entry> {
		self.layers
			.iter()
			.map(|layer| layer.entry.clone())
			.collect()
	}

	pub async fn apply(
		mut self,
		cli: &mut Cli,
		shell: Kind,
		entries: Vec<Entry>,
		index: usize,
	) -> tg::Result<()> {
		// Undo the affected layers without changing the running shell.
		let original = std::env::vars().collect::<Environment>();
		let mut current = original.clone();
		for layer in self.layers.drain(index..).rev() {
			layer.restore(&mut current);
		}

		// Recover the host once if any replacement skips the environments below it.
		let mut host = current.clone();
		if entries[index..].iter().any(|entry| entry.no_inherit) {
			for layer in self.layers.iter().rev() {
				layer.restore(&mut host);
			}
		}

		// Evaluate each replacement against its parent or the host environment.
		for entry in entries.into_iter().skip(index) {
			let input = if entry.no_inherit { &host } else { &current };
			let path = util::build_environment_executable(cli, &entry.reference).await?;
			let target = util::run_environment_executable(&path, input).await?;
			let changes = util::changes(&current, &target);
			current = target;
			let layer = Layer { changes, entry };
			self.layers.push(layer);
		}

		// Publish one change after all the builds have succeeded.
		let mut changes = util::changes(&original, &current);
		let path = if self.layers.is_empty() && self.directories.is_empty() {
			None
		} else {
			let path = util::state_path()?;
			util::write_state(&path, &self)?;
			let value = path
				.into_os_string()
				.into_string()
				.map_err(|_| tg::error!("the environment state path is not valid UTF-8"))?;
			Some(value)
		};
		let change = Change {
			current: path,
			previous: original.get(KEY).cloned(),
		};
		changes.insert(KEY.to_owned(), change);
		let code = util::create_shell_code(shell, &changes);
		print!("{code}");

		Ok(())
	}
}

impl Layer {
	fn restore(&self, env: &mut Environment) {
		for (key, change) in &self.changes {
			let expected = &change.current;
			let mut previous = change.previous.clone();
			let actual = env.get(key);
			if actual != expected.as_ref() {
				let ("PATH", Some(actual), Some(expected)) = (key.as_str(), actual, expected)
				else {
					continue;
				};
				previous = restore_path(actual, expected, previous.as_deref());
			}
			if let Some(value) = previous {
				env.insert(key.clone(), value);
			} else {
				env.remove(key);
			}
		}
	}
}

fn restore_path(actual: &str, expected: &str, previous: Option<&str>) -> Option<String> {
	// Match repeated entries one at a time to preserve the user's additions.
	let mut added = expected.split(':').collect::<Vec<_>>();
	let mut removed = Vec::new();
	for entry in previous.into_iter().flat_map(|path| path.split(':')) {
		if let Some(index) = added.iter().position(|item| *item == entry) {
			added.remove(index);
		} else {
			removed.push(entry);
		}
	}
	let mut entries = actual.split(':').collect::<Vec<_>>();
	for entry in added {
		if let Some(index) = entries.iter().position(|item| *item == entry) {
			entries.remove(index);
		}
	}
	entries.extend(removed);

	(!entries.is_empty()).then(|| entries.join(":"))
}
