use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Get a secret's metadata, without its value or its checksum.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// The checksum that the value must match, which allows the get without network access.
	#[usage(long)]
	pub checksum: Option<tg::Checksum>,

	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub output: tangram_cli_core::print::OutputOptions,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	pub secret: tg::Referent<tg::secret::Selector>,

	#[usage(flatten)]
	pub selection: tangram_cli_core::print::selection::group::Args,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

	let client = cli.client().await?;
	let arg = tg::secret::get::Arg {
		checksum: args.checksum,
		location: args.location.get_for_options(&args.secret),
	};
	let output = client
		.try_get_secret(&args.secret.node, arg)
		.await
		.map_err(
			|error| tg::error!(!error, secret = %args.secret.node, "failed to get the secret"),
		)?
		.ok_or_else(|| tg::error!(secret = %args.secret.node, "failed to find the secret"))?;
	args.output.apply(&mut args.print, &output)?;
	cli.print_record(&output.data, args.print).await?;
	Ok(())
}
