use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Delete a group.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	pub group: tg::group::Selector,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let arg = tg::group::delete::Arg {
		location: args.location.get(),
	};
	client
		.delete_group(&args.group, arg)
		.await
		.map_err(|error| tg::error!(!error, group = %args.group, "failed to delete the group"))?;
	Ok(())
}
