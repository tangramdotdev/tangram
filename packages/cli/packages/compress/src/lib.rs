use {
	tangram_cli_core::Cli, tangram_cli_process::build::Output, tangram_client::prelude::*,
	usage_rs as usage,
};

/// Compress a blob or a file.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub build: tangram_cli_process::build::Options,

	#[usage(long, short)]
	pub format: tg::CompressionFormat,

	pub reference: tg::Reference,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let input = tangram_cli_reference::resolve_object(cli, &args.reference).await?;
	let (input, blob) = match tg::Object::with_referent(input) {
		tg::Object::Blob(blob) => (tg::Either::Left(blob), true),
		tg::Object::File(file) => (tg::Either::Right(file), false),
		_ => return Err(tg::error!("expected a blob or file")),
	};
	let format = args.format;
	let command = tg::builtin::compress_command(input, format);
	let command = command
		.store_with_instance(&client)
		.await
		.map_err(|error| tg::error!(!error, "failed to store the command"))?;
	let reference = tg::Reference::with_object(command.into());
	let options = args.build;
	let transform = options.checkout.is_none();
	let args = tangram_cli_process::build::Args {
		options: options.clone(),
		reference: Some(reference),
		trailing: Vec::new(),
	};
	let output = tangram_cli_process::build::build(cli, args).await?;
	let output = match output {
		Output::Value(value) if transform && blob && !value.is_null() => {
			let file: tg::File = value.try_into()?;
			Output::Value(file.contents_with_instance(&client).await?.into())
		},
		output => output,
	};
	tangram_cli_process::build::print_build_output(cli, &options, output).await
}
