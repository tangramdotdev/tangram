use {
	crate::stack::State,
	tangram_cli_core::{
		Cli,
		print::{Cell, Row, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// List active environments from bottom to top.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub columns: Columns,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,
}

tangram_cli_core::columns!(directory, inherit, protected, reference);

#[derive(serde::Serialize)]
struct Entry {
	directory: bool,
	inherit: bool,
	protected: bool,
	reference: tg::Reference,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.columns.apply(&mut args.print)?;
	let entries = State::load()?
		.entries()
		.into_iter()
		.map(|entry| Entry {
			directory: entry.directory,
			inherit: !entry.no_inherit,
			protected: entry.protected,
			reference: entry.reference,
		})
		.collect::<Vec<_>>();
	cli.print_table(&entries, args.print, |entries| {
		let mut table = Table::new(["Directory", "Inherit", "Protected", "Reference"]);
		for entry in entries {
			table.push(Row::new([
				Cell::boolean(entry.directory),
				Cell::boolean(entry.inherit),
				Cell::boolean(entry.protected),
				Cell::text(&entry.reference),
			]));
		}
		Ok(table)
	})
	.await?;
	Ok(())
}
