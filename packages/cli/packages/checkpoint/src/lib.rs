use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

pub mod abort;
pub mod continue_;
pub mod count;
pub mod unwatch;
pub mod wait;
pub mod watch;

#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(subcommand)]
	pub command: Command,
}

#[derive(Clone, Debug, usage::Subcommands)]
pub enum Command {
	Abort(self::abort::Args),
	/// Continue a paused hit.
	Continue(self::continue_::Args),
	/// Print the number of matching hits that a watch has seen.
	Count(self::count::Args),
	/// Remove a watch and release its paused hits.
	Unwatch(self::unwatch::Args),
	/// Wait for the oldest paused hit of a pausing watch and return it, or wait for a counting watch to reach a count.
	Wait(self::wait::Args),
	/// Watch for hits to pause, to panic at, or to count.
	Watch(self::watch::Args),
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	match args.command {
		Command::Abort(args) => {
			crate::abort::run(cli, args).await?;
		},
		Command::Continue(args) => {
			crate::continue_::run(cli, args).await?;
		},
		Command::Count(args) => {
			crate::count::run(cli, args).await?;
		},
		Command::Unwatch(args) => {
			crate::unwatch::run(cli, args).await?;
		},
		Command::Wait(args) => {
			crate::wait::run(cli, args).await?;
		},
		Command::Watch(args) => {
			crate::watch::run(cli, args).await?;
		},
	}
	Ok(())
}
