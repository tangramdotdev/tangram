use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Resolve a reference to an ID or a graph pointer.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Only use cached remote results.
	#[usage(long)]
	pub cached: bool,

	#[usage(flatten)]
	pub locations: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	pub reference: tg::Reference,

	#[usage(flatten)]
	pub time_to_live: tangram_cli_reference::TimeToLive,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.print.validate_referent()?;
	args.locations.set_from_reference_if_unset(&args.reference);
	let reference = args.locations.apply_to_reference(&args.reference);
	let arg = tg::resolve::Arg {
		cached: args.cached,
		time_to_live: args.time_to_live.get(),
		..Default::default()
	};
	let (reference, relative) = tangram_cli_reference::prepare(&reference).await?;
	let client = cli.client().await?;
	let stream = client
		.try_resolve(&reference, arg)
		.await
		.map_err(|error| tg::error!(!error, %reference, "failed to resolve the reference"))?;
	let mut output = cli
		.render_progress_stream(stream)
		.await
		.map_err(|error| tg::error!(!error, %reference, "failed to resolve the reference"))?
		.ok_or_else(|| tg::error!(%reference, "failed to resolve the reference"))?;
	if args.print.raw {
		return Cli::print_raw(&output).await;
	}
	if relative {
		tangram_cli_reference::relativize(&mut output.referent)?;
	}
	Cli::print_referent(&output.referent, &args.print)?;
	Ok(())
}
