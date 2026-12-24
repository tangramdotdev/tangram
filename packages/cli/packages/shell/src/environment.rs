use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

pub mod activate;
pub mod deactivate;
pub mod directory;
pub mod list;
pub mod reload;

/// Manage the current shell's environment stack.
#[derive(Clone, Debug, usage::Args)]
#[usage(
	args_conflicts_with_subcommands = true,
	subcommand_negates_reqs = true,
	subcommand_precedence_over_arg = true
)]
pub struct Args {
	#[usage(flatten)]
	pub args: list::Args,

	#[usage(subcommand)]
	pub command: Option<Command>,
}

#[derive(Clone, Debug, usage::Subcommands)]
pub enum Command {
	Activate(activate::Args),

	Deactivate(deactivate::Args),

	Directory(directory::Args),

	#[usage(visible_alias = "ls")]
	List(list::Args),

	Reload(reload::Args),
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	match args.command.unwrap_or(Command::List(args.args)) {
		Command::Activate(args) => activate::run(cli, args).await?,
		Command::Deactivate(args) => deactivate::run(cli, args).await?,
		Command::Directory(args) => directory::run(cli, args).await?,
		Command::List(args) => list::run(cli, args).await?,
		Command::Reload(args) => reload::run(cli, args).await?,
	}
	Ok(())
}

fn shell(shell: Option<crate::Kind>) -> tg::Result<crate::Kind> {
	shell.ok_or_else(|| {
		tg::error!(
			"load the shell integration with `tg shell integration <shell>` before changing the environment"
		)
	})
}
