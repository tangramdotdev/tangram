use {tangram_client::prelude::*, usage_rs as usage};

mod stack;
mod util;

pub mod completion;
pub mod environment;
pub mod integration;

/// Manage shell integration.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(subcommand)]
	pub command: Command,
}

#[derive(Clone, Debug, usage::Subcommands)]
pub enum Command {
	Completion(self::completion::Args),
	Integration(self::integration::Args),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, usage::ValueEnum)]
pub enum Kind {
	Bash,
	Fish,
	Nu,
	Zsh,
}

pub async fn run(
	args: Args,
	completion: impl FnOnce(usage::complete::Shell) -> String,
) -> tg::Result<()> {
	match args.command {
		Command::Completion(args) => {
			crate::completion::run(args, completion);
		},
		Command::Integration(args) => {
			crate::integration::run(args).await?;
		},
	}
	Ok(())
}
