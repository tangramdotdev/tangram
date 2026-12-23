use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Delete an organization.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	pub organization: tg::organization::Selector,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let arg = tg::organization::delete::Arg {
		location: args.location.get(),
	};
	client.delete_organization(&args.organization, arg).await.map_err(
		|error| tg::error!(!error, organization = %args.organization, "failed to delete the organization"),
	)?;
	Ok(())
}
