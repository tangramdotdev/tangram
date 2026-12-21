use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Row, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Delete a tag.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	pub pattern: tg::specifier::Pattern,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(long)]
	pub recursive: bool,

	#[usage(flatten)]
	pub selection: Columns,
}

tangram_cli_core::columns!(
	id, specifier;
	rows: tangram_cli_core::print::selection::Rows::Nested("deleted")
);

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

	args.print.validate_table()?;

	let client = cli.client().await?;
	let arg = tg::tag::delete::Arg {
		location: args.location.get(),
		pattern: args.pattern.clone(),
		recursive: args.recursive,
	};
	let output = client
		.delete_tags(arg)
		.await
		.map_err(|error| tg::error!(!error, pattern = %args.pattern, "failed to delete the tag"))?;
	cli.print_table(&output, args.print, |output| {
		let mut table = Table::new(["Specifier", "ID"]);
		for tag in &output.deleted {
			table.push(Row::new([Cell::text(&tag.specifier), Cell::id(&tag.id)]));
		}
		Ok(table)
	})
	.await?;
	Ok(())
}
