use {
	crate::{
		Kind,
		util::{self, Mutation},
	},
	std::collections::BTreeMap,
	tangram_cli_core::Cli,
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Update the shell environment from the current directory configuration.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(value_enum)]
	pub shell: Kind,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let reference = reference(cli)?;
	let state = util::load_shell_state(util::STATE)?;
	let active = state
		.as_ref()
		.filter(|state| state.directory)
		.map(|state| &state.reference);
	if active == reference.as_ref() {
		return Ok(());
	}

	// Restore the base environment before switching directories.
	let mut current = std::env::vars().collect::<BTreeMap<_, _>>();
	let mut mutations = Vec::new();
	if let Some(state) = &state {
		mutations = util::restore_shell(state, &mut current);
	}

	// Activate the new directory or clear the previous one.
	if let Some(reference) = reference {
		let (changes, state) = crate::activate::activate(cli, &current, reference, true).await?;
		mutations.extend(changes);
		mutations.push(util::save_shell_state(util::STATE, &state)?);
		cli.print_info_message(&format!("activated {}", state.reference.node()));
	} else if let Some(active) = active {
		mutations.push(Mutation::Unset {
			key: util::STATE.to_owned(),
		});
		cli.print_info_message(&format!("deactivated {active}"));
	}
	let code = util::create_shell_code(args.shell, &mutations);
	print!("{code}");

	Ok(())
}

pub(crate) fn reference(cli: &Cli) -> tg::Result<Option<tg::Reference>> {
	let path = std::env::current_dir()
		.map_err(|error| tg::error!(!error, "failed to get the current directory"))?;
	let path = std::fs::canonicalize(path)
		.map_err(|error| tg::error!(!error, "failed to canonicalize the current directory"))?;
	let Some((directory, desired)) = util::get_shell_directory(cli, &path) else {
		return Ok(None);
	};
	let directory = directory
		.to_str()
		.ok_or_else(|| tg::error!("the directory path is not valid UTF-8"))?;
	let reference = format!("{directory}#{}", desired.export)
		.parse::<tg::Reference>()
		.map_err(|error| tg::error!(!error, "failed to parse the shell directory reference"))?;

	Ok(Some(reference))
}
