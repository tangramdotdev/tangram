use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Get a process.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Get the process's availability.
	#[usage(long, requires = "--raw")]
	pub availability: bool,

	#[usage(flatten)]
	pub fields: Fields,

	#[usage(flatten)]
	pub locations: tangram_cli_core::location::Args,

	/// Get the process's metadata.
	#[usage(long, requires = "--raw")]
	pub metadata: bool,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	pub reference: tg::Reference,
}

tangram_cli_core::fields!(get tg::process::get::Output;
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

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.fields.apply(&mut args.print)?;

	args.locations.set_from_reference_if_unset(&args.reference);
	let process = tangram_cli_reference::resolve_process_with_locations(
		cli,
		&args.reference,
		&args.locations,
	)
	.await?;

	let client = cli.client().await?;
	let id = process.node.clone();
	let location = args.locations.get_for_options(&process);
	let process = tg::Process::<tg::Value>::with_referent(process);
	let options = tg::process::get::Options {
		availability: args.availability,
		location,
		metadata: args.metadata,
	};
	let output = process
		.get_with_instance(&client, options)
		.await
		.map_err(|error| tg::error!(!error, %id, "failed to get the process"))?;
	print_output(cli, &output, args.print).await
}
