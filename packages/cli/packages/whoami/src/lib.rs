use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Print the current principal.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::StringOptions,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let location = args.location.to_location()?;
	let client = cli.client().await?;
	let arg = tg::whoami::Arg {
		location: location.map(Into::into),
	};
	let principal = client
		.whoami(arg)
		.await
		.map_err(|error| tg::error!(!error, "failed to get the principal"))?;
	if args.print.raw {
		return Cli::print_raw(&principal).await;
	}
	Cli::print_string(principal, &args.print)?;
	Ok(())
}
