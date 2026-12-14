use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Create a user token.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	args.print.validate_table()?;

	let client = cli.client().await?;
	let arg = tg::user::token::create::Arg {
		location: args.location.get(),
	};
	let output = client
		.create_user_token(arg)
		.await
		.map_err(|error| tg::error!(!error, "failed to create the user token"))?;
	cli.print_table(&output.data, args.print, |data| {
		Ok(super::get::render(data))
	})
	.await?;

	Ok(())
}
