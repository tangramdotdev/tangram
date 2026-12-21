use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Create a runner.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(long)]
	pub owner: Option<tg::principal::Selector>,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(flatten)]
	pub selection: Fields,
}

tangram_cli_core::fields!(
	id, token, token_id;
	aliases: &[("token", "/token/token"), ("token_id", "/token/id")],
	payload: Some("data")
);

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

	args.print.validate_table()?;

	let client = cli.client().await?;
	let arg = tg::runner::create::Arg {
		location: args.location.get(),
		owner: args.owner,
	};
	let output = client
		.create_runner(arg)
		.await
		.map_err(|error| tg::error!(!error, "failed to create the runner"))?;
	cli.print_record(&output, args.print).await?;

	Ok(())
}
