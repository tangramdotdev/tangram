use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Restart the server.
#[derive(Clone, Debug, usage::Args)]
#[usage(args_override_self = false)]
pub struct Args {}

pub async fn run(cli: &mut Cli, _args: Args) -> tg::Result<()> {
	let client = cli.create_client()?;
	cli.restart_server(&client).await?;
	Ok(())
}
