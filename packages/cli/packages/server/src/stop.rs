use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Stop the server.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Whether to send SIGKILL to the server if it does not exit after SIGTERM.
	#[usage(
		default_missing = "true",
		long = "force",
		overrides = "--no-force",
		require_equals = true,
		value_name = "BOOL"
	)]
	force: Option<bool>,

	#[usage(
		default_missing = "true",
		long = "no-force",
		overrides = "--force",
		require_equals = true,
		value_name = "BOOL"
	)]
	no_force: Option<bool>,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	cli.refuse_url()?;
	let force = args
		.force
		.or(args.no_force.map(|value| !value))
		.unwrap_or(false);
	if force {
		cli.force_stop_server().await?;
	} else {
		cli.stop_server().await?;
	}
	Ok(())
}
