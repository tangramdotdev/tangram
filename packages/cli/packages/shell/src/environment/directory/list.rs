use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Row, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// List environment directories.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub columns: Columns,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,
}

tangram_cli_core::columns!(directory, export, inherit);

#[derive(deser::Serialize)]
struct Entry<'a> {
	directory: &'a str,
	export: &'a str,
	inherit: bool,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.columns.apply(&mut args.print)?;

	let directories = cli
		.config
		.as_ref()
		.and_then(|config| config.shell.as_ref())
		.and_then(|shell| shell.directories.clone())
		.unwrap_or_default();
	let rows = directories
		.iter()
		.map(|(path, directory)| Entry {
			directory: path,
			export: &directory.export,
			inherit: !directory.no_inherit,
		})
		.collect::<Vec<_>>();
	cli.print_table(&rows, args.print, |items| {
		let mut table = Table::new(["Directory", "Export", "Inherit"]);
		for entry in items {
			table.push(Row::new([
				Cell::text(entry.directory),
				Cell::text(entry.export),
				Cell::boolean(entry.inherit),
			]));
		}
		Ok(table)
	})
	.await?;
	Ok(())
}
