use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Create a secret and print its metadata. Read the value from stdin or prompt without echo on a terminal.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub ancestors: tangram_cli_core::node::Ancestors,

	#[usage(flatten)]
	pub fields: super::get::Fields,

	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	pub specifier: tg::Specifier,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.fields.apply(&mut args.print)?;
	args.print.validate_table()?;

	let value = crate::value::read().await?;
	let client = cli.client().await?;
	let arg = tg::secret::create::Arg {
		ancestors: args.ancestors.get(),
		location: args.location.get(),
		specifier: args.specifier.clone(),
		value,
	};
	let output = client.create_secret(arg).await.map_err(
		|error| tg::error!(!error, specifier = %args.specifier, "failed to create the secret"),
	)?;
	if args.print.raw {
		return Cli::print_raw(&output).await;
	}
	cli.print_record(&output.data, args.print).await?;
	Ok(())
}
