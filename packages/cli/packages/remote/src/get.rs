use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Get a remote.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(long)]
	pub principal: Option<tg::principal::Selector>,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	/// The remote's ID or name.
	pub remote: tg::remote::Selector,

	#[usage(flatten)]
	pub selection: Fields,
}

tangram_cli_core::fields!(id, name, principal, trusted, url);

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

	let client = cli.client().await?;
	let arg = tg::remote::get::Arg {
		principal: args.principal,
	};
	let output = client
		.try_get_remote(&args.remote, arg)
		.await
		.map_err(|error| tg::error!(!error, remote = %args.remote, "failed to get the remote"))?
		.ok_or_else(|| tg::error!(remote = %args.remote, "failed to find the remote"))?;
	if args.print.raw {
		return Cli::print_raw(&output).await;
	}
	cli.print_record(&output.data, args.print).await?;
	Ok(())
}
