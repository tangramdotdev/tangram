use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Replace a secret's value and print its metadata. Read the value from stdin or prompt without echo on a terminal.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub fields: super::get::Fields,

	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	pub secret: tg::Referent<tg::secret::Selector>,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.fields.apply(&mut args.print)?;
	args.print.validate_table()?;

	let value = crate::value::read().await?;
	let client = cli.client().await?;
	let arg = tg::secret::write::Arg {
		location: args.location.get_for_options(&args.secret),
		value,
	};
	let output = client
		.try_write_secret(&args.secret.node, arg)
		.await
		.map_err(
			|error| tg::error!(!error, secret = %args.secret.node, "failed to write the secret"),
		)?
		.ok_or_else(|| tg::error!(secret = %args.secret.node, "failed to find the secret"))?;
	if args.print.raw {
		return Cli::print_raw(&output).await;
	}
	cli.print_record(&output.data, args.print).await?;
	Ok(())
}
