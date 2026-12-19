use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

pub mod delete;
pub mod get;
pub mod grant;
pub mod list;
pub mod revoke;

/// Manage grants.
#[derive(Clone, Debug, usage::Args)]
#[usage(
	args_conflicts_with_subcommands = true,
	subcommand_negates_reqs = true,
	subcommand_precedence_over_arg = true
)]
pub struct Args {
	#[usage(flatten)]
	pub args: crate::grant::Args,

	#[usage(subcommand)]
	pub command: Option<Command>,
}

#[derive(Clone, Debug, usage::Subcommands)]
pub enum Command {
	Add(self::grant::Args),

	#[usage(visible_alias = "remove", visible_alias = "rm")]
	Delete(self::delete::Args),

	Get(self::get::Args),

	#[usage(visible_alias = "ls")]
	List(self::list::Args),
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	match args.command.unwrap_or(Command::Add(args.args)) {
		Command::Add(args) => crate::grant::run(cli, args).await?,
		Command::Delete(args) => crate::delete::run(cli, args).await?,
		Command::Get(args) => crate::get::run(cli, args).await?,
		Command::List(args) => crate::list::run(cli, args).await?,
	}

	Ok(())
}
