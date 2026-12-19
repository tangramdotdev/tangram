use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Get a grant.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	pub grant: tg::Referent<tg::grant::Id>,

	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub output: tangram_cli_core::print::OutputOptions,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(flatten)]
	pub selection: tangram_cli_core::print::selection::grant::Args,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

	let client = cli.client().await?;
	let arg = tg::grant::get::Arg {
		location: args.location.get_for_options(&args.grant),
	};
	let grant = args.grant.node;
	let output = client
		.try_get_grant(&grant, arg)
		.await
		.map_err(|error| tg::error!(!error, %grant, "failed to get the grant"))?
		.ok_or_else(|| tg::error!(%grant, "failed to find the grant"))?;
	args.output.apply(&mut args.print, &output)?;
	if !args.output.verbose {
		cli.print_info_location(output.location.as_ref())?;
	}
	cli.print_record(&output.data, args.print).await?;

	Ok(())
}
