use {tangram_cli_core::Cli, tangram_client::prelude::*};

pub mod abort;
pub mod continue_;
pub mod disable;
pub mod enable;
pub mod wait;

#[derive(Clone, Debug, clap::Args)]
#[group(skip)]
pub struct Args {
	#[command(subcommand)]
	pub command: Command,
}

#[derive(Clone, Debug, clap::Subcommand)]
pub enum Command {
	Abort(self::abort::Args),
	/// Continue a paused hit.
	Continue(self::continue_::Args),
	/// Remove a watch and release its paused hits.
	Disable(self::disable::Args),
	/// Watch for hits to pause or panic.
	Enable(self::enable::Args),
	/// Wait for the oldest paused hit and return it.
	Wait(self::wait::Args),
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	match args.command {
		Command::Abort(args) => {
			crate::abort::run(cli, args).await?;
		},
		Command::Continue(args) => {
			crate::continue_::run(cli, args).await?;
		},
		Command::Disable(args) => {
			crate::disable::run(cli, args).await?;
		},
		Command::Enable(args) => {
			crate::enable::run(cli, args).await?;
		},
		Command::Wait(args) => {
			crate::wait::run(cli, args).await?;
		},
	}
	Ok(())
}
