use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

pub mod token;

/// Work with authorization.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(subcommand)]
	pub command: Command,
}

#[derive(Clone, Debug, usage::Subcommands)]
pub enum Command {
	Token(self::token::Args),
}

pub async fn run(cli: &Cli, args: Args) -> tg::Result<()> {
	match args.command {
		Command::Token(args) => crate::token::run(cli, args).await?,
	}

	Ok(())
}
