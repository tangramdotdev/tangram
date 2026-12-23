use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Manage an organization's billing payment method.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	pub organization: tg::organization::Selector,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let arg = tg::organization::billing::manage::Arg {
		location: args.location.get(),
	};
	let output = client
		.manage_organization_billing(&args.organization, arg)
		.await
		.map_err(
			|error| tg::error!(!error, organization = %args.organization, "failed to manage the organization billing"),
		)?;
	cli.open_url(&output.url);

	Ok(())
}
