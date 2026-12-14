use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Get a process.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub options: Options,

	pub reference: tg::Reference,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Options {
	/// Get the process's availability.
	#[usage(long)]
	pub availability: bool,

	#[usage(flatten)]
	pub locations: tangram_cli_core::location::Args,

	/// Get the process's metadata.
	#[usage(long)]
	pub metadata: bool,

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
	let options_ = tg::process::get::Options {
		availability: options.availability,
		location,
		metadata: options.metadata,
	};
	let output = process
		.get_with_instance(&client, options_)
		.await
		.map_err(|error| tg::error!(!error, %id, "failed to get the process"))?;
	if let Some(metadata) = output.metadata {
		let metadata = serde_json::to_string(&metadata)
			.map_err(|error| tg::error!(!error, "failed to serialize the metadata"))?;
		cli.print_info_message(&metadata);
	}
	if let Some(availability) = output.availability {
		let availability = serde_json::to_string(&availability)
			.map_err(|error| tg::error!(!error, "failed to serialize the availability"))?;
		cli.print_info_message(&availability);
	}
	let data = if options.print.tokens.get() {
		output.data
	} else {
		output.data.without_location_and_tokens()
	};
	cli.print_table(&data, options.print, render).await?;
	Ok(())
}

fn render(data: &tg::process::Data) -> tg::Result<Table> {
	let command = match &data.command.node {
		tg::Either::Left(command) => Cell::id(command.id()?),
		tg::Either::Right(id) => Cell::id(id),
	};
	let table = Table::record([
		("Command", command),
		("Status", crate::print::outcome(data)),
		("Host", Cell::text(&data.host)),
		("Created", Cell::timestamp(data.created_at)),
		(
			"Started",
			data.started_at.map_or_else(Cell::empty, Cell::timestamp),
		),
		(
			"Finished",
			data.finished_at.map_or_else(Cell::empty, Cell::timestamp),
		),
		("Exit", crate::print::exit(data.exit)),
		("Cacheable", Cell::boolean(data.cacheable)),
		(
			"Sandbox",
			data.sandbox.as_ref().map_or_else(Cell::empty, Cell::id),
		),
		("Owner", Cell::text(&data.owner)),
	]);
	Ok(table)
}
