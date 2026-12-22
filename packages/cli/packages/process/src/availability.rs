use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Row, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Get a process's availability.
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
	let process = tangram_cli_reference::resolve_process_with_locations(
		cli,
		&args.reference,
		&options.locations,
	)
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
	let options_ = tg::process::availability::Options { location };
	let output = process
		.availability_with_instance(&client, options_)
		.await
		.map_err(|error| tg::error!(!error, %id, "failed to get the process's availability"))?;
	cli.print_table(&output, options.print, |data| {
		let mut table = Table::new(["Scope", "Available", "Command", "Error", "Log", "Output"]);
		table.push(Row::new([
			Cell::text("Node"),
			Cell::empty(),
			Cell::boolean(data.node_command_objects),
			Cell::boolean(data.node_error_objects),
			Cell::boolean(data.node_log_objects),
			Cell::boolean(data.node_output_objects),
		]));
		table.push(Row::new([
			Cell::text("Subtree"),
			Cell::boolean(data.subtree),
			Cell::boolean(data.subtree_command_objects),
			Cell::boolean(data.subtree_error_objects),
			Cell::boolean(data.subtree_log_objects),
			Cell::boolean(data.subtree_output_objects),
		]));
		Ok(table)
	})
	.await?;
	Ok(())
}
