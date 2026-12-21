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

	#[usage(flatten)]
	pub selection: Columns,
}

tangram_cli_core::columns!(available, command, error, log, output, scope);

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Options {
	#[usage(flatten)]
	pub locations: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,
}

#[derive(serde::Serialize)]
struct Entry {
	#[serde(skip_serializing_if = "Option::is_none")]
	available: Option<bool>,

	#[serde(skip_serializing_if = "tangram_util::serde::is_false")]
	command: bool,

	#[serde(skip_serializing_if = "tangram_util::serde::is_false")]
	error: bool,

	#[serde(skip_serializing_if = "tangram_util::serde::is_false")]
	log: bool,

	#[serde(skip_serializing_if = "tangram_util::serde::is_false")]
	output: bool,

	scope: &'static str,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.options.print)?;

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
	let rows = [
		Entry {
			available: None,
			command: output.node_command_objects,
			error: output.node_error_objects,
			log: output.node_log_objects,
			output: output.node_output_objects,
			scope: "Node",
		},
		Entry {
			available: Some(output.subtree),
			command: output.subtree_command_objects,
			error: output.subtree_error_objects,
			log: output.subtree_log_objects,
			output: output.subtree_output_objects,
			scope: "Subtree",
		},
	];
	cli.print_rows(&output, options.print, &rows, table).await?;
	Ok(())
}

fn table(rows: &[Entry]) -> Table {
	let mut table = Table::new(["Scope", "Available", "Command", "Error", "Log", "Output"]);
	for row in rows {
		table.push(Row::new([
			Cell::text(row.scope),
			row.available.map_or_else(Cell::empty, Cell::boolean),
			Cell::boolean(row.command),
			Cell::boolean(row.error),
			Cell::boolean(row.log),
			Cell::boolean(row.output),
		]));
	}
	table
}
