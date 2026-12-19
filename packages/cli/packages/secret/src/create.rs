use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Create a secret with a value that is read from stdin, or prompted for without echo on a terminal, and print the value's checksum.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// The algorithm of the printed checksum.
	#[usage(default = "sha256", long)]
	pub algorithm: tg::checksum::Algorithm,

	#[usage(flatten)]
	pub ancestors: tangram_cli_core::node::Ancestors,

	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub output: tangram_cli_core::print::OutputOptions,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(flatten)]
	pub selection: tangram_cli_core::print::selection::group::Args,

	pub specifier: tg::Specifier,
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
	let arg = tg::secret::create::Arg {
		ancestors: args.ancestors.get(),
		location: args.location.get(),
		specifier: args.specifier.clone(),
		value,
	};
	let output = client.create_secret(arg).await.map_err(
		|error| tg::error!(!error, specifier = %args.specifier, "failed to create the secret"),
	)?;
	if record {
		args.output.apply(&mut args.print, &output)?;
		cli.print_record(&output.data, args.print).await?;
	} else {
		Cli::print_string(checksum, &args.print)?;
	}
	Ok(())
}
