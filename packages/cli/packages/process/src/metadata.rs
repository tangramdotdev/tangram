use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Row, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Get process metadata.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub options: Options,

	pub reference: tg::Reference,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Options {
	#[usage(flatten)]
	pub locations: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let mut options = args.options;
	options
		.locations
		.set_from_reference_if_unset(&args.reference);
	let process =
		tangram_cli_reference::get_process_with_locations(cli, &args.reference, &options.locations)
			.await?;
	run_inner(cli, process, options).await
}

pub async fn run_inner(
	cli: &mut Cli,
	process: tg::Referent<tg::process::Id>,
	options: Options,
) -> tg::Result<()> {
	let client = cli.client().await?;
	let id = process.node.clone();
	let location = options.locations.get_for_options(&process);
	let process = tg::Process::<tg::Value>::with_referent(process);
	let options_ = tg::process::metadata::Options { location };
	let output = process
		.metadata_with_instance(&client, options_)
		.await
		.map_err(|error| tg::error!(!error, %id, "failed to get the process metadata"))?;
	cli.print_table(&output, options.print, |data| {
		let mut table = Table::new([
			"Scope", "Objects", "Count", "Depth", "Size", "Solvable", "Solved",
		]);
		table.push(Row::new([
			Cell::text("Subtree"),
			Cell::text("Processes"),
			data.subtree.count.map_or_else(Cell::empty, Cell::number),
			data.subtree.depth.map_or_else(Cell::empty, Cell::number),
			Cell::empty(),
			Cell::empty(),
			Cell::empty(),
		]));
		for (name, node, subtree) in [
			(
				"Command",
				&data.node.command_objects,
				&data.subtree.command_objects,
			),
			(
				"Error",
				&data.node.error_objects,
				&data.subtree.error_objects,
			),
			("Log", &data.node.log_objects, &data.subtree.log_objects),
			(
				"Output",
				&data.node.output_objects,
				&data.subtree.output_objects,
			),
		] {
			for (scope, objects) in [("Node", node), ("Subtree", subtree)] {
				table.push(Row::new([
					Cell::text(scope),
					Cell::text(name),
					objects.count.map_or_else(Cell::empty, Cell::number),
					objects.depth.map_or_else(Cell::empty, Cell::number),
					objects.size.map_or_else(Cell::empty, Cell::number),
					objects.solvable.map_or_else(Cell::empty, Cell::boolean),
					objects.solved.map_or_else(Cell::empty, Cell::boolean),
				]));
			}
		}
		Ok(table)
	})
	.await?;
	Ok(())
}
