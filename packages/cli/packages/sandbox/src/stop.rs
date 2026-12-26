use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Stop a sandbox.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	pub sandbox: tg::sandbox::Id,

	/// Wait for the sandbox to be stopped.
	#[usage(long)]
	pub wait: bool,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let id = args.sandbox;
	let arg = tg::sandbox::stop::Arg {
		location: args.location.get(),
		wait: args.wait,
	};
	client
		.try_stop_sandbox(&id, arg)
		.await
		.map_err(|error| tg::error!(!error, sandbox = %id, "failed to stop the sandbox"))?
		.ok_or_else(
			|| tg::error!(sandbox = %id, "failed to find the sandbox, or to prove permission to it"),
		)?;
	Ok(())
}
