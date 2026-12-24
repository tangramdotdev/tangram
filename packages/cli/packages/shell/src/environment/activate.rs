use {
	crate::{
		Kind,
		stack::{Entry, State, normalize},
	},
	tangram_cli_core::Cli,
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Push an environment or reload an existing one in place.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Start from the host environment.
	#[usage(long)]
	pub no_inherit: bool,

	/// Require --force to deactivate this environment.
	#[usage(long)]
	pub protect: bool,

	#[usage(default = ".#env")]
	pub reference: tg::Reference,

	#[usage(hide, long, value_enum)]
	pub shell: Option<Kind>,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let shell = super::shell(args.shell)?;
	let state = State::load()?;
	let reference = normalize(args.reference)?;
	let mut entries = state.entries();
	let index = if let Some(index) = entries
		.iter()
		.position(|entry| entry.reference == reference)
	{
		let entry = &mut entries[index];
		entry.no_inherit |= args.no_inherit;
		entry.protected |= args.protect;
		index
	} else {
		let index = entries.len();
		let entry = Entry {
			directory: false,
			no_inherit: args.no_inherit,
			protected: args.protect,
			reference,
		};
		entries.push(entry);
		index
	};
	state.apply(cli, shell, entries, index).await?;
	Ok(())
}
