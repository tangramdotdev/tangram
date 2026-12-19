use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// List runner tokens.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Fetch all pages.
	#[usage(long)]
	pub all: bool,

	/// Continue from this cursor.
	#[usage(long)]
	pub cursor: Option<String>,

	/// The maximum number of entries per page (default: 100, maximum: 1000).
	#[usage(long)]
	pub limit: Option<u64>,

	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub output: tangram_cli_core::print::OutputOptions,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	pub runner: tg::runner::Id,

	#[usage(flatten)]
	pub selection: tangram_cli_core::print::selection::tokens::Args,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;
	let expand = args.print.selection.expand();

	// List the runner tokens.
	let client = cli.client().await?;
	let arg = tg::runner::token::list::Arg {
		cursor: args.cursor,
		expand,
		limit: args.limit,
		location: args.location.get(),
	};
	let output = if args.all {
		client.list_all_runner_tokens(&args.runner, arg).await
	} else {
		client.list_runner_tokens(&args.runner, arg).await
	}
	.map_err(|error| tg::error!(!error, "failed to list the runner tokens"))?;

	// Print the output.
	args.output.apply(&mut args.print, &output)?;
	cli.print_records(&output.data, args.print, &["id"]).await?;
	if !args.output.verbose
		&& let Some(cursor) = output.cursor
	{
		cli.print_info_message(&format!("Next cursor: {cursor}"));
	}

	Ok(())
}
