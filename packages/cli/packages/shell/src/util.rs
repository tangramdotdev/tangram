use {
	crate::stack::{Change, Environment, KEY, State},
	futures::FutureExt as _,
	std::{
		collections::BTreeMap,
		fmt::Write as _,
		io::Write as _,
		os::unix::fs::OpenOptionsExt as _,
		path::{Path, PathBuf},
		process::Stdio,
	},
	tangram_cli_core::Cli,
	tangram_client::prelude::*,
};

pub(super) fn state_path() -> tg::Result<PathBuf> {
	let path = std::env::var_os("XDG_STATE_HOME")
		.map(PathBuf::from)
		.or_else(|| {
			let path = std::env::home_dir()?.join(".local/state");
			Some(path)
		})
		.ok_or_else(|| tg::error!("failed to get the home directory, set XDG_STATE_HOME"))?
		.join("tangram/environment/state");
	std::fs::create_dir_all(&path)
		.map_err(|error| tg::error!(!error, "failed to create the state directory"))?;
	let bytes = rand::random::<[u8; 10]>();
	let bytes = tg::id::ENCODING.encode(&bytes);
	let name = format!("{bytes}.json");
	let path = path.join(name);
	Ok(path)
}

pub(super) fn load_state(path: impl AsRef<Path>) -> tg::Result<Option<State>> {
	let path = path.as_ref();
	let state = match std::fs::read_to_string(path) {
		Ok(state) => state,
		Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
			return Ok(None);
		},
		Err(error) => {
			return Err(tg::error!(
				!error,
				path = %path.display(),
				"failed to read the environment state file"
			));
		},
	};
	let state = deser_json::from_str(&state).map_err(
		|error| tg::error!(!error, path = %path.display(), "failed to deserialize the environment state"),
	)?;
	Ok(Some(state))
}

pub(super) fn write_state(path: &Path, state: &State) -> tg::Result<()> {
	let json = tangram_util::json::to_string_pretty(state)
		.map(String::into_bytes)
		.map_err(|error| tg::error!(!error, "failed to serialize the environment state"))?;
	let temporary = path.with_extension("json.tmp");
	std::fs::OpenOptions::new()
		.write(true)
		.create_new(true)
		.mode(0o600)
		.open(&temporary)
		.and_then(|mut file| file.write_all(&json))
		.map_err(|error| tg::error!(!error, "failed to write the environment state file"))?;
	std::fs::rename(&temporary, path)
		.map_err(|error| tg::error!(!error, "failed to commit the environment state file"))?;
	Ok(())
}

pub(super) fn changes(current: &Environment, target: &Environment) -> BTreeMap<String, Change> {
	let mut changes = BTreeMap::new();
	for key in current
		.keys()
		.chain(target.keys().filter(|key| !current.contains_key(*key)))
	{
		let previous = current.get(key);
		let next = target.get(key);
		if previous == next || ignored(key) {
			continue;
		}
		let change = Change {
			current: next.cloned(),
			previous: previous.cloned(),
		};
		changes.insert(key.clone(), change);
	}
	changes
}

pub(super) fn create_shell_code(shell: super::Kind, changes: &BTreeMap<String, Change>) -> String {
	let mut output = String::new();
	for (key, change) in changes {
		if let Some(value) = &change.current {
			let value = quote(shell, value);
			match shell {
				super::Kind::Bash | super::Kind::Zsh => {
					writeln!(output, "export {key}={value}").unwrap();
				},
				super::Kind::Fish => writeln!(output, "set -gx {key} {value}").unwrap(),
				super::Kind::Nu => writeln!(output, "load-env {{ {key}: {value} }}").unwrap(),
			}
		} else {
			match shell {
				super::Kind::Bash | super::Kind::Zsh => writeln!(output, "unset {key}").unwrap(),
				super::Kind::Fish => writeln!(output, "set -e {key}").unwrap(),
				super::Kind::Nu => writeln!(output, "hide-env {key}").unwrap(),
			}
		}
	}
	output
}

pub(super) async fn build_environment_executable(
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
	let tg::Value::String(path) = output.into_value()? else {
		return Err(tg::error!(%reference, "expected the environment to build an executable"));
	};
	let path = PathBuf::from(path);
	Ok(path)
}

pub(super) async fn run_environment_executable(
	path: &Path,
	current: &Environment,
) -> tg::Result<Environment> {
	// Run the environment executable with the requested input.
	let output = tokio::process::Command::new(path)
		.arg("-0")
		.env_clear()
		.envs(current)
		.env_remove(KEY)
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
			"the environment process exited unsuccessfully"
		));
	}

	// Parse the output and preserve the variables managed by the shell and Tangram.
	let mut env = current
		.iter()
		.filter(|(key, _)| ignored(key))
		.map(|(key, value)| (key.clone(), value.clone()))
		.collect::<Environment>();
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

fn ignored(key: &str) -> bool {
	matches!(
		key,
		"_" | "OLDPWD"
			| "PPID"
			| "PWD"
			| "SHLVL"
			| KEY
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
		super::Kind::Nu => deser_json::to_string(value).unwrap(),
	}
}
