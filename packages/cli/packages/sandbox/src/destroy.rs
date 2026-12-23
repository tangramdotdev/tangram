use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Destroy a sandbox.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	pub sandbox: tg::sandbox::Id,

	/// Wait for the sandbox to be destroyed.
	#[usage(long)]
	pub wait: bool,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let id = args.sandbox;
	let arg = tg::sandbox::destroy::Arg {
		error: None,
		location: args.location.get(),
		wait: args.wait,
	};
	client
		.destroy_sandbox(&id, arg)
		.await
		.map_err(|error| tg::error!(!error, sandbox = %id, "failed to destroy the sandbox"))?;
	Ok(())
}
