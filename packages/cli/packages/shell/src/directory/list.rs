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
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let directories = cli
		.config
		.as_ref()
		.and_then(|config| config.shell.as_ref())
		.and_then(|shell| shell.directories.clone())
		.unwrap_or_default();
	cli.print_table(&directories, args.print, |items| {
		let mut table = Table::new(["Directory", "Export"]);
		for (path, directory) in items {
			table.push(Row::new([Cell::text(path), Cell::text(&directory.export)]));
		}
		Ok(table)
	})
	.await?;
	Ok(())
}
