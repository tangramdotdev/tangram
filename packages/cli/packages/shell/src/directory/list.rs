use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Row, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// List shell directories.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(flatten)]
	pub selection: Columns,
}

tangram_cli_core::columns!(directory, export);

#[derive(serde::Serialize)]
struct Entry<'a> {
	directory: &'a str,
	export: &'a str,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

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
		})
		.collect::<Vec<_>>();
	cli.print_rows(&directories, args.print, &rows, |items| {
		let mut table = Table::new(["Directory", "Export"]);
		for entry in items {
			table.push(Row::new([
				Cell::text(entry.directory),
				Cell::text(entry.export),
			]));
		}
		table
	})
	.await?;
	Ok(())
}
