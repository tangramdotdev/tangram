use {
	crate::{
		Kind,
		stack::{Entry, State},
	},
	tangram_cli_core::Cli,
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Update the environments for the current directory.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(value_enum)]
	pub shell: Kind,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	// Collect registered ancestors from the root down.
	let mut state = State::load()?;
	let directories = cli
		.config
		.as_ref()
		.and_then(|config| config.shell.as_ref())
		.and_then(|shell| shell.directories.as_ref());
	let mut desired = Vec::new();
	if let Some(directories) = directories {
		let path = std::env::current_dir()
			.map_err(|error| tg::error!(!error, "failed to get the current directory"))?;
		for path in path.ancestors() {
			let Some(directory) = path.to_str().and_then(|path| directories.get(path)) else {
				continue;
			};
			let reference = tg::Reference::new(
				tg::reference::Node::Path(path.to_owned()),
				tg::reference::Options::default(),
				Some(directory.export.clone()),
			);
			let entry = Entry {
				directory: true,
				no_inherit: directory.no_inherit,
				protected: false,
				reference,
			};
			desired.push(entry);
		}
		desired.reverse();
	}

	// Keep shared ancestors and remember popped environments until the next visit.
	if state.directories == desired {
		return Ok(());
	}
	let shared = state
		.directories
		.iter()
		.zip(&desired)
		.take_while(|(a, b)| a == b)
		.count();
	let old = state.entries();
	let mut entries = old.clone();
	entries.retain(|entry| {
		!entry.directory
			|| entry.protected
			|| desired[..shared]
				.iter()
				.any(|other| other.reference == entry.reference)
	});
	for entry in &desired[shared..] {
		if !entries
			.iter()
			.any(|other| other.reference == entry.reference)
		{
			entries.push(entry.clone());
		}
	}
	state.directories = desired;
	let index = old.iter().zip(&entries).take_while(|(a, b)| a == b).count();
	state.apply(cli, args.shell, entries, index).await?;

	Ok(())
}
