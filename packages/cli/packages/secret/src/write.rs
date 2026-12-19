use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Replace a secret's value with one that is read from stdin, or prompted for without echo on a terminal, and print the value's checksum.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// The algorithm of the printed checksum.
	#[usage(default = "sha256", long)]
	pub algorithm: tg::checksum::Algorithm,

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
	let record = args.output.verbose || args.print.selection.is_explicit();

	if record {
		args.print.validate_table()?;
	} else {
		args.print.validate_string()?;
	}

	let value = crate::value::read().await?;
	let checksum = crate::value::checksum(&value, args.algorithm);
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
	if record {
		args.output.apply(&mut args.print, &output)?;
		cli.print_record(&output.data, args.print).await?;
	} else {
		Cli::print_string(checksum, &args.print)?;
	}
	Ok(())
}
