use {
	tangram_cli_core::Cli, tangram_cli_process::build::Output, tangram_client::prelude::*,
	usage_rs as usage,
};

/// Archive an artifact.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub build: tangram_cli_process::build::Options,

	#[usage(long)]
	pub compression: Option<tg::CompressionFormat>,

	#[usage(long)]
	pub format: tg::ArchiveFormat,

	pub reference: tg::Reference,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let artifact = tangram_cli_reference::resolve_artifact(cli, &args.reference).await?;
	let artifact = tg::Artifact::with_referent(artifact);
	tg::builtin::validate_archive_artifact_with_instance(&artifact, &client).await?;
	let format = args.format;
	let compression = args.compression;
	let command = tg::builtin::archive_command(&artifact, format, compression);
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
		Output::Value(value) if transform && !value.is_null() => {
			let file: tg::File = value.try_into()?;
			Output::Value(file.contents_with_instance(&client).await?.into())
		},
		output => output,
	};
	tangram_cli_process::build::print_build_output(cli, &options, output).await
}
