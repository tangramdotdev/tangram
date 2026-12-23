use {
	tangram_cli_core::Cli, tangram_cli_process::build::Output, tangram_client::prelude::*,
	usage_rs as usage,
};

/// Compute a checksum.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// The checksum algorithm to use.
	#[usage(default = "sha256", long)]
	pub algorithm: tg::checksum::Algorithm,

	#[usage(flatten)]
	pub build: tangram_cli_process::build::Options,

	/// The blob or file to checksum.
	pub reference: tg::Reference,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let referent = tangram_cli_reference::resolve_with_follow(cli, &args.reference).await?;
	let object = referent
		.into_graph_edge()?
		.node
		.try_unwrap_object()
		.map_err(|_| tg::error!("expected a blob or file"))?;
	let input = if let Ok(blob) = tg::Blob::try_from(object.clone()) {
		tg::Either::Left(blob)
	} else if let Ok(file) = tg::File::try_from(object) {
		tg::Either::Right(file)
	} else {
		return Err(tg::error!("expected a blob or file"));
	};
	let command = tg::builtin::checksum_command(input, args.algorithm);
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
			Output::Value(file.text_with_instance(&client).await?.into())
		},
		output => output,
	};
	tangram_cli_process::build::print_build_output(cli, &options, output).await
}
