use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Get a process.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub options: Options,

	pub reference: tg::Reference,

	#[usage(flatten)]
	pub selection: Fields,
}

tangram_cli_core::fields!(
	id,
	cacheable,
	checksum,
	children,
	command,
	created_at,
	creator,
	debug,
	error,
	exit,
	finished_at,
	host,
	log,
	output,
	owner,
	retry,
	sandbox,
	started_at,
	status,
	stderr,
	stdin,
	stdout,
	tty
);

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
	let options_ = tg::process::get::Options {
		availability: options.availability,
		location,
		metadata: options.metadata,
	};
	let output = process
		.get_with_instance(&client, options_)
		.await
		.map_err(|error| tg::error!(!error, %id, "failed to get the process"))?;
	if options.print.raw {
		return Cli::print_raw(&output).await;
	}
	if let Some(metadata) = &output.metadata {
		let metadata = serde_json::to_string(metadata)
			.map_err(|error| tg::error!(!error, "failed to serialize the metadata"))?;
		cli.print_info_message(&metadata);
	}
	if let Some(availability) = &output.availability {
		let availability = serde_json::to_string(availability)
			.map_err(|error| tg::error!(!error, "failed to serialize the availability"))?;
		cli.print_info_message(&availability);
	}
	cli.print_record(&output.data, options.print).await?;
	Ok(())
}
