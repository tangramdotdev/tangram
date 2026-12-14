use {tangram_client::prelude::*, usage_rs as usage};

pub mod update;

/// Manage Tangram.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(subcommand)]
	pub command: Command,
}

#[derive(Clone, Debug, usage::Subcommands)]
pub enum Command {
	Update(self::update::Args),
}

pub async fn run(args: Args) -> tg::Result<()> {
	match args.command {
		Command::Update(args) => {
			crate::update::run(args).await?;
		},
	}
	Ok(())
}
