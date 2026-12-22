use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Bundle an artifact.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	pub reference: tg::Reference,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	args.print.validate_referent()?;

	let client = cli.client().await?;
	let artifact = tangram_cli_reference::resolve_artifact(cli, &args.reference).await?;
	let artifact = tg::Artifact::with_id(artifact.node);
	let artifact = tg::builtin::bundle_with_instance(&artifact, &client).await?;
	artifact
		.store_with_instance(&client)
		.await
		.map_err(|error| tg::error!(!error, "failed to store the artifact"))?;
	Cli::print_referent(&tg::Referent::with_node(artifact.id()), &args.print)?;

	Ok(())
}
