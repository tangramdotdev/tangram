use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

mod value;

pub mod create;
pub mod delete;
pub mod get;
pub mod read;
pub mod write;

/// Manage secrets.
#[derive(Clone, Debug, usage::Args)]
#[usage(args_override_self = false)]
pub struct Args {
	#[usage(subcommand)]
	pub command: Command,
}

#[derive(Clone, Debug, usage::Subcommands)]
pub enum Command {
	#[usage(alias = "add")]
	Create(self::create::Args),

	#[usage(alias = "remove", alias = "rm")]
	Delete(self::delete::Args),

	Get(self::get::Args),

	Read(self::read::Args),

	Write(self::write::Args),
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	match args.command {
		Command::Create(args) => crate::create::run(cli, args).await?,
		Command::Delete(args) => crate::delete::run(cli, args).await?,
		Command::Get(args) => crate::get::run(cli, args).await?,
		Command::Read(args) => crate::read::run(cli, args).await?,
		Command::Write(args) => crate::write::run(cli, args).await?,
	}
	Ok(())
}
