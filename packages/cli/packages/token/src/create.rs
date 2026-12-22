use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Create a token.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub fields: Fields,

	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(long)]
	pub principal: Option<tg::Principal>,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,
}

tangram_cli_core::fields!(id, created_at, principal, token; payload: Some("data"));

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.fields.apply(&mut args.print)?;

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
	if args.print.raw {
		return Cli::print_raw(&output).await;
	}
	cli.print_record(&output, args.print).await?;

	Ok(())
}
