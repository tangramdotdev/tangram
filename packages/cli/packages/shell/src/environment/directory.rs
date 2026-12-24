use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

pub mod delete;
pub mod list;
pub mod put;
pub mod update;

/// Manage automatic environments, applied from the outermost directory inward.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(subcommand)]
	pub command: Command,
}

#[derive(Clone, Debug, usage::Subcommands)]
pub enum Command {
	#[usage(name = "remove", visible_alias = "rm")]
	Delete(self::delete::Args),

	#[usage(visible_alias = "ls")]
	List(self::list::Args),

	#[usage(name = "add")]
	Put(self::put::Args),

	#[usage(hide)]
	Update(self::update::Args),
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	match args.command {
		Command::Delete(args) => {
			delete::run(cli, args).await?;
		},
		Command::List(args) => {
			list::run(cli, args).await?;
		},
		Command::Put(args) => {
			put::run(cli, args).await?;
		},
		Command::Update(args) => {
			update::run(cli, args).await?;
		},
	}
	Ok(())
}
