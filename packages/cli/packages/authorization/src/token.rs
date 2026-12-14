use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

pub mod decode;
pub mod encode;

/// Work with authorization tokens.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(subcommand)]
	pub command: Command,
}

#[derive(Clone, Debug, usage::Subcommands)]
pub enum Command {
	Decode(self::decode::Args),
	Encode(self::encode::Args),
}

pub async fn run(cli: &Cli, args: Args) -> tg::Result<()> {
	match args.command {
		Command::Decode(args) => crate::token::decode::run(cli, args).await?,
		Command::Encode(args) => crate::token::encode::run(args)?,
	}

	Ok(())
}
