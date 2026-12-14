use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Get a remote.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(long)]
	pub principal: Option<tg::principal::Selector>,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	/// The remote's ID or name.
	pub remote: tg::remote::Selector,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let arg = tg::remote::get::Arg {
		principal: args.principal,
	};
	let output = client
		.try_get_remote(&args.remote, arg)
		.await
		.map_err(|error| tg::error!(!error, remote = %args.remote, "failed to get the remote"))?
		.ok_or_else(|| tg::error!(remote = %args.remote, "failed to find the remote"))?;
	cli.print_table(&output.data, args.print, |data| {
		Ok(Table::record([
			("ID", Cell::id(&data.id)),
			("Name", Cell::text(&data.name)),
			("URL", Cell::text(&data.url)),
			("Principal", Cell::text(&data.principal)),
			("Trusted", Cell::boolean(data.trusted)),
		]))
	})
	.await?;
	Ok(())
}
