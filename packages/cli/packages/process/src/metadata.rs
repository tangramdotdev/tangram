use {
	tangram_cli_core::{Cli, print::metadata},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Get process metadata.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub options: Options,

	pub reference: tg::Reference,

	#[usage(flatten)]
	pub selection: Columns,
}

tangram_cli_core::columns!(count, depth, objects, scope, size, solvable, solved);

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Options {
	#[usage(flatten)]
	pub locations: tangram_cli_core::location::Args,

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
	let options_ = tg::process::metadata::Options { location };
	let output = process
		.metadata_with_instance(&client, options_)
		.await
		.map_err(|error| tg::error!(!error, %id, "failed to get the process metadata"))?;
	let rows = metadata::process_rows(&output);
	cli.print_rows(&output, options.print, &rows, metadata::table)
		.await?;
	Ok(())
}
