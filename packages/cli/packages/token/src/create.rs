use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Create a token.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(long)]
	pub principal: Option<tg::Principal>,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	args.print.validate_table()?;

	let client = cli.client().await?;
	let arg = tg::token::create::Arg {
		location: args.location.get(),
		principal: args.principal,
	};
	let output = client
		.create_token(arg)
		.await
		.map_err(|error| tg::error!(!error, "failed to create the token"))?;
	cli.print_table(&output, args.print, tangram_cli_core::print::Table::fields)
		.await?;

	Ok(())
}
