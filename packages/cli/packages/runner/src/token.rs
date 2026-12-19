use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

pub mod create;
pub mod delete;
pub mod get;
pub mod list;

/// Manage runner tokens.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(subcommand)]
	pub command: Command,
}

#[derive(Clone, Debug, usage::Subcommands)]
pub enum Command {
	#[usage(visible_alias = "add")]
	Create(self::create::Args),

	#[usage(visible_alias = "remove", visible_alias = "rm")]
	Delete(self::delete::Args),

	Get(self::get::Args),

	#[usage(visible_alias = "ls")]
	List(self::list::Args),
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	match args.command {
		Command::Create(args) => {
			crate::token::create::run(cli, args).await?;
		},
		Command::Delete(args) => {
			crate::token::delete::run(cli, args).await?;
		},
		Command::Get(args) => crate::token::get::run(cli, args).await?,
		Command::List(args) => crate::token::list::run(cli, args).await?,
	}

	Ok(())
}
