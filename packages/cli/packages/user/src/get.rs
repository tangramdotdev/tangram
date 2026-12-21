use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Get a user.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Only use cached remote results. Do not fetch from remotes.
	#[usage(long)]
	pub cached: bool,

	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(flatten)]
	pub selection: Fields,

	#[usage(flatten)]
	pub time_to_live: tangram_cli_reference::TimeToLive,

	pub user: tg::Referent<tg::user::Selector>,
}

tangram_cli_core::fields!(id, emails, name, specifier);

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

	let client = cli.client().await?;
	let arg = tg::user::get::Arg {
		cached: args.cached,
		location: args.location.get_for_options(&args.user),
		time_to_live: args.time_to_live.get(),
	};
	let user = client
		.try_get_user(&args.user.node, arg)
		.await
		.map_err(|error| tg::error!(!error, user = %args.user.node, "failed to get the user"))?
		.ok_or_else(|| tg::error!(user = %args.user.node, "failed to find the user"))?;
	if args.print.raw {
		return Cli::print_raw(&user).await;
	}
	cli.print_info_location(user.location.as_ref())?;
	cli.print_record(&user.data, args.print).await?;
	Ok(())
}
