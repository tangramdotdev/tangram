use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

pub mod add;
pub mod list;
pub mod remove;

/// Manage organization members.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(subcommand)]
	pub command: Command,
}

#[derive(Clone, Debug, usage::Subcommands)]
pub enum Command {
	Add(self::add::Args),

	#[usage(visible_alias = "ls")]
	List(self::list::Args),

	#[usage(visible_alias = "delete", visible_alias = "rm")]
	Remove(self::remove::Args),
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	match args.command {
		Command::Add(args) => {
			crate::members::add::run(cli, args).await?;
		},
		Command::List(args) => {
			crate::members::list::run(cli, args).await?;
		},
		Command::Remove(args) => {
			crate::members::remove::run(cli, args).await?;
		},
	}
	Ok(())
}
