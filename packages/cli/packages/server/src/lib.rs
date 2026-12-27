use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

#[cfg(feature = "tsrs")]
pub use tsrs_core::ARENA_RANGES;

pub mod config;
pub mod log;
pub mod restart;
pub mod run;
pub mod start;
pub mod status;
pub mod stop;

/// Manage the server.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(subcommand)]
	pub command: Command,
}

#[derive(Clone, Debug, usage::Subcommands)]
pub enum Command {
	Log(self::log::Args),
	Restart(self::restart::Args),
	Run(self::run::Args),
	Start(self::start::Args),
	Status(self::status::Args),
	Stop(self::stop::Args),
}

/// Reserve the compiler arena before other subsystems map memory.
pub fn initialize_tsrs() -> tg::Result<()> {
	#[cfg(feature = "tsrs")]
	tsrs_core::try_reserve_arena()
		.map_err(|error| tg::error!(!error, "failed to reserve the tsrs arena"))?;
	Ok(())
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	if !matches!(args.command, Command::Run(_)) {
		cli.require_server_directory()?;
	}
	match args.command {
		Command::Log(args) => {
			self::log::run(cli, args).await?;
		},
		Command::Restart(args) => {
			self::restart::run(cli, args).await?;
		},
		Command::Run(args) => {
			Box::pin(self::run::run(cli, args)).await?;
		},
		Command::Start(args) => {
			self::start::run(cli, args).await?;
		},
		Command::Status(args) => {
			self::status::run(cli, args).await?;
		},
		Command::Stop(args) => {
			self::stop::run(cli, args).await?;
		},
	}
	Ok(())
}
