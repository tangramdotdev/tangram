use {
	futures::FutureExt as _,
	std::{
		collections::{BTreeMap, BTreeSet},
		fmt::Write as _,
		io::Write as _,
		os::unix::fs::OpenOptionsExt as _,
		path::{Path, PathBuf},
		process::Stdio,
	},
	tangram_cli_core::Cli,
	tangram_client::prelude::*,
};

pub(super) const BASE: &str = "TANGRAM_SHELL_BASE";
pub(super) const STATE: &str = "TANGRAM_SHELL_STATE";

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct State {
	#[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
	pub current: BTreeMap<String, Option<String>>,

	#[serde(default)]
	pub directory: bool,

	#[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
	pub previous: BTreeMap<String, Option<String>>,

	pub reference: tg::Reference,
}

#[derive(Clone, Debug)]
pub enum Mutation {
	Set { key: String, value: String },
	Unset { key: String },
}

pub(super) fn get_shell_directory(
	cli: &Cli,
	path: &Path,
) -> Option<(PathBuf, tangram_cli_core::config::ShellDirectory)> {
	let directories = cli
		.config
		.as_ref()
		.and_then(|config| config.shell.as_ref())
		.and_then(|shell| shell.directories.as_ref())?;
	let mut directories = directories
		.iter()
		.map(|(directory, value)| (PathBuf::from(directory), value))
		.collect::<Vec<_>>();
	directories.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
	let (directory, value) = directories
		.into_iter()
		.rev()
		.find(|(directory, _)| path.starts_with(directory))?;
	let directory = (directory, value.clone());

	Some(directory)
}

pub(super) fn load_shell_state(key: &str) -> tg::Result<Option<State>> {
	let Some(path) = std::env::var_os(key).map(PathBuf::from) else {
		return Ok(None);
	};
	let state = match std::fs::read_to_string(&path) {
		Ok(state) => state,
		Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
			return Ok(None);
		},
		Err(error) => {
			return Err(tg::error!(
				!error,
				path = %path.display(),
				"failed to read the shell state file"
			));
		},
	};
	let state = serde_json::from_str(&state).map_err(
		|error| tg::error!(!error, path = %path.display(), "failed to deserialize the shell state"),
	)?;
	Ok(Some(state))
}

pub(super) fn save_shell_state(key: &str, state: &State) -> tg::Result<Mutation> {
	let path = shell_state_path()?;
	let json = serde_json::to_vec_pretty(state)
		.map_err(|error| tg::error!(!error, "failed to serialize the shell state"))?;
	let temporary = path.with_extension("json.tmp");
	let mut file = std::fs::OpenOptions::new()
		.write(true)
		.create_new(true)
		.mode(0o600)
		.open(&temporary)
		.map_err(|error| tg::error!(!error, "failed to create the shell state file"))?;
	file.write_all(&json)
		.map_err(|error| tg::error!(!error, "failed to write the shell state"))?;
	std::fs::rename(&temporary, &path)
		.map_err(|error| tg::error!(!error, "failed to commit the shell state file"))?;
	let value = path
		.into_os_string()
		.into_string()
		.map_err(|_| tg::error!("the shell state path is not valid UTF-8"))?;
	let mutation = Mutation::Set {
		key: key.to_owned(),
		value,
	};
	Ok(mutation)
}

pub(super) fn restore_shell(
	state: &State,
	current: &mut BTreeMap<String, String>,
) -> Vec<Mutation> {
	let mut mutations = Vec::new();
	let mut preserved = Vec::new();
	for (key, state_current) in &state.current {
		let current = current.get(key.as_str()).cloned();
		let mut previous = state.previous.get(key.as_str()).cloned().flatten();
		if current != *state_current {
			let (Some(current), Some(state_current), "PATH") =
				(&current, state_current, key.as_str())
			else {
				preserved.push(key.clone());
				continue;
			};
			previous = restore_path(current, state_current, previous.as_deref());
		}
		if current == previous {
			continue;
		}
		match previous {
			Some(value) => {
				mutations.push(Mutation::Set {
					key: key.clone(),
					value,
				});
			},
			None => {
				mutations.push(Mutation::Unset { key: key.clone() });
			},
		}
	}
	if !preserved.is_empty() {
		Cli::print_warning_message(&format!(
			"preserved environment variables: {}.",
			preserved.join(", ")
		));
	}
	apply_shell_mutations(current, &mutations);

	mutations
}

pub(super) fn create_shell_mutations(
	current: &BTreeMap<String, String>,
	target: &BTreeMap<String, String>,
) -> (
	Vec<Mutation>,
	BTreeMap<String, Option<String>>,
	BTreeMap<String, Option<String>>,
) {
	let keys = current
		.keys()
		.chain(target.keys())
		.cloned()
		.collect::<BTreeSet<_>>();
	let mut mutations = Vec::new();
	let mut previous = BTreeMap::new();
	let mut next = BTreeMap::new();
	for key in keys {
		if ignored(&key) {
			continue;
		}
		let key_previous = current.get(&key).cloned();
		let key_current = target.get(&key).cloned();
		if key_previous == key_current {
			continue;
		}
		match key_current.clone() {
			Some(value) => {
				mutations.push(Mutation::Set {
					key: key.clone(),
					value,
				});
			},
			None => {
				mutations.push(Mutation::Unset { key: key.clone() });
			},
		}
		previous.insert(key.clone(), key_previous);
		next.insert(key, key_current);
	}
	(mutations, previous, next)
}

pub(super) fn create_shell_code(shell: super::Kind, mutations: &[Mutation]) -> String {
	let mut output = String::new();
	for mutation in mutations {
		match mutation {
			Mutation::Set { key, value } => {
				let value = quote(shell, value);
				match shell {
					super::Kind::Bash | super::Kind::Zsh => {
						writeln!(output, "export {key}={value}").unwrap();
					},
					super::Kind::Fish => {
						writeln!(output, "set -gx {key} {value}").unwrap();
					},
					super::Kind::Nu => {
						writeln!(output, "load-env {{ {key}: {value} }}").unwrap();
					},
				}
			},
			Mutation::Unset { key } => match shell {
				super::Kind::Bash | super::Kind::Zsh => {
					writeln!(output, "unset {key}").unwrap();
				},
				super::Kind::Fish => {
					writeln!(output, "set -e {key}").unwrap();
				},
				super::Kind::Nu => {
					writeln!(output, "hide-env {key}").unwrap();
				},
			},
		}
	}
	output
}

pub(super) fn apply_shell_mutations(env: &mut BTreeMap<String, String>, mutations: &[Mutation]) {
	for mutation in mutations {
		match mutation {
			Mutation::Set { key, value } => {
				env.insert(key.clone(), value.clone());
			},
			Mutation::Unset { key } => {
				env.remove(key);
			},
		}
	}
}

pub(super) async fn build_shell_executable(
	cli: &mut Cli,
	reference: &tg::Reference,
) -> tg::Result<PathBuf> {
	let options = tangram_cli_process::build::Options {
		checkout: Some(None),
		..Default::default()
	};
	let args = tangram_cli_process::build::Args {
		options,
		reference: Some(reference.clone()),
		trailing: Vec::new(),
	};
	let output = tangram_cli_process::build::build(cli, args).boxed().await?;
	let path = output.into_value()?.unwrap_string();
	let path = PathBuf::from(path);
	Ok(path)
}

pub(super) async fn run_shell_executable(
	path: &Path,
	current: &BTreeMap<String, String>,
) -> tg::Result<BTreeMap<String, String>> {
	let output = tokio::process::Command::new(path)
		.arg("-0")
		.env_clear()
		.envs(current)
		.env_remove(BASE)
		.env_remove(STATE)
		.stdin(Stdio::null())
		.stdout(Stdio::piped())
		.stderr(Stdio::inherit())
		.output()
		.await
		.map_err(|error| {
			tg::error!(
				!error,
				path = %path.display(),
				"failed to spawn the process"
			)
		})?;
	if !output.status.success() {
		let status = output.status;
		let code = status
			.code()
			.map_or_else(|| "<none>".to_owned(), |code| code.to_string());
		return Err(tg::error!(
			%code,
			path = %path.display(),
			"the shell environment process exited unsuccessfully"
		));
	}
	let mut env = BTreeMap::new();
	for record in output.stdout.split(|byte| *byte == 0) {
		if record.is_empty() {
			continue;
		}
		let Some(index) = record.iter().position(|byte| *byte == b'=') else {
			continue;
		};
		let key = std::str::from_utf8(&record[..index])
			.map_err(|error| tg::error!(!error, "failed to parse an env key"))?;
		let value = std::str::from_utf8(&record[index + 1..])
			.map_err(|error| tg::error!(!error, "failed to parse an env value"))?;
		if ignored(key) {
			continue;
		}
		env.insert(key.to_owned(), value.to_owned());
	}
	Ok(env)
}

fn restore_path(current: &str, state_current: &str, previous: Option<&str>) -> Option<String> {
	// Find the entries that the shell added and removed.
	let mut added = state_current.split(':').collect::<Vec<_>>();
	let mut removed = Vec::new();
	for entry in previous.into_iter().flat_map(|path| path.split(':')) {
		if let Some(index) = added.iter().position(|added| *added == entry) {
			added.remove(index);
		} else {
			removed.push(entry);
		}
	}

	// Remove the added entries and append the removed entries.
	let mut entries = current.split(':').collect::<Vec<_>>();
	for entry in added {
		if let Some(index) = entries.iter().position(|current| *current == entry) {
			entries.remove(index);
		}
	}
	entries.extend(removed);

	(!entries.is_empty()).then(|| entries.join(":"))
}

fn shell_state_path() -> tg::Result<PathBuf> {
	let path = std::env::var_os("XDG_STATE_HOME")
		.map(PathBuf::from)
		.or_else(|| {
			let path = std::env::home_dir()?.join(".local/state");
			Some(path)
		})
		.ok_or_else(|| tg::error!("failed to get the home directory, set XDG_STATE_HOME"))?
		.join("tangram/shell/state");
	std::fs::create_dir_all(&path)
		.map_err(|error| tg::error!(!error, "failed to create the state directory"))?;
	let bytes = rand::random::<[u8; 10]>();
	let bytes = tg::id::ENCODING.encode(&bytes);
	let name = format!("{bytes}.json");
	let path = path.join(name);
	Ok(path)
}

fn ignored(key: &str) -> bool {
	matches!(
		key,
		"_" | "OLDPWD"
			| "PPID"
			| "PWD"
			| "SHLVL"
			| BASE
			| STATE
			| "TANGRAM_CONFIG"
			| "TANGRAM_DIRECTORY"
			| "TANGRAM_OUTPUT"
			| "TANGRAM_START"
			| "TANGRAM_TOKEN"
			| "TANGRAM_TRACING"
			| "TANGRAM_URL"
	)
}

fn quote(shell: super::Kind, value: &str) -> String {
	match shell {
		super::Kind::Bash | super::Kind::Fish | super::Kind::Zsh => {
			let value = value.replace('\'', "'\"'\"'");
			format!("'{value}'")
		},
		super::Kind::Nu => {
			let value = value.replace('\'', "''");
			format!("'{value}'")
		},
	}
}
