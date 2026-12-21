use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// List runners.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Fetch all pages.
	#[usage(long)]
	pub all: bool,

	/// List runners for every owner. Requires root.
	#[usage(long, conflicts = "--owner")]
	pub any_owner: bool,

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

	/// List runners for this owner. Defaults to the current principal.
	#[usage(long, conflicts = "--any-owner")]
	pub owner: Option<tg::principal::Selector>,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(flatten)]
	pub selection: tangram_cli_core::print::selection::runners::Args,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;
	let expand = args.print.selection.expand();

	// List the runners.
	let client = cli.client().await?;
	let owner = if args.any_owner {
		Some(tg::Filter::Any)
	} else {
		args.owner.map(tg::Filter::Exact)
	};
	let arg = tg::runner::list::Arg {
		cursor: args.cursor,
		expand,
		limit: args.limit,
		location: args.location.get(),
		owner,
	};
	let output = if args.all {
		client.list_all_runners(arg).await
	} else {
		client.list_runners(arg).await
	}
	.map_err(|error| tg::error!(!error, "failed to list the runners"))?;

	// Print the output.
	args.output.apply_list(&mut args.print, &output)?;
	cli.print_records(&output.items, args.print, &["id"])
		.await?;
	if !args.output.verbose
		&& let Some(cursor) = output.cursor
	{
		cli.print_info_message(&format!("Next cursor: {cursor}"));
	}

	Ok(())
}
