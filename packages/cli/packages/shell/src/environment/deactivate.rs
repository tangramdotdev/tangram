use {
	crate::{
		Kind,
		stack::{State, normalize},
	},
	tangram_cli_core::Cli,
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Pop the top environment or remove a specific environment.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Allow removal of a protected environment.
	#[usage(long)]
	pub force: bool,

	pub reference: Option<tg::Reference>,

	#[usage(hide, long, value_enum)]
	pub shell: Option<Kind>,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let shell = super::shell(args.shell)?;
	let state = State::load()?;
	let mut entries = state.entries();
	let index = if let Some(reference) = args.reference {
		let reference = normalize(reference)?;
		entries
			.iter()
			.position(|entry| entry.reference == reference)
			.ok_or_else(|| tg::error!(%reference, "the environment is not active"))?
	} else if entries.is_empty() {
		return Ok(());
	} else {
		entries.len() - 1
	};
	if entries[index].protected && !args.force {
		return Err(
			tg::error!(reference = %entries[index].reference, "the environment is protected, use --force to deactivate it"),
		);
	}
	entries.remove(index);
	state.apply(cli, shell, entries, index).await?;
	Ok(())
}
