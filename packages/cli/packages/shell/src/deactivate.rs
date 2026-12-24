use {
	crate::{
		Kind,
		util::{self, Mutation},
	},
	tangram_cli_core::Cli,
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Deactivate the shell environment.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(value_enum)]
	pub shell: Kind,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let state = util::load_shell_state(util::STATE)?;
	if crate::directory::update::reference(cli)?.is_some()
		|| state.as_ref().is_some_and(|state| state.directory)
	{
		return Err(tg::error!(
			"cannot deactivate the current directory's shell environment"
		));
	}
	if std::env::var_os(util::STATE).is_none() {
		return Ok(());
	}
	let mut mutations = if let Some(state) = state {
		let mut current = std::env::vars().collect();
		let mutations = util::restore_shell(&state, &mut current);
		cli.print_info_message(&format!("deactivated {}", state.reference));
		mutations
	} else {
		Vec::new()
	};
	mutations.push(Mutation::Unset {
		key: util::STATE.to_owned(),
	});
	let code = util::create_shell_code(args.shell, &mutations);
	print!("{code}");

	Ok(())
}
