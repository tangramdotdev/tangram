use {
	crate::{Kind, stack::State},
	tangram_cli_core::Cli,
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Rebuild all active environments from bottom to top.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(hide, long, value_enum)]
	pub shell: Option<Kind>,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let shell = super::shell(args.shell)?;
	let state = State::load()?;
	let entries = state.entries();
	state.apply(cli, shell, entries, 0).await?;
	Ok(())
}
