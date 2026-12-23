use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Bundle an artifact.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	pub reference: tg::Reference,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let artifact = tangram_cli_reference::resolve_artifact(cli, &args.reference).await?;
	let artifact = tg::Artifact::with_referent(artifact);
	let artifact = tg::bundle_with_instance(&artifact, &client).await?;
	artifact
		.store_with_instance(&client)
		.await
		.map_err(|error| tg::error!(!error, "failed to store the artifact"))?;
	println!("{}", artifact.id());

	Ok(())
}
