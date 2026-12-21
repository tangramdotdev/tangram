use {std::path::PathBuf, tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// List watches.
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
	pub output: tangram_cli_core::print::OutputOptions,

	/// Filter watches by path.
	pub path: Option<PathBuf>,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(flatten)]
	pub selection: tangram_cli_core::print::selection::watches::Args,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

	// List the watches.
	let client = cli.client().await?;
	let path = match args.path {
		Some(path) => Some(
			tangram_util::fs::canonicalize_parent(&path)
				.await
				.map_err(|error| tg::error!(!error, "failed to canonicalize the path"))?,
		),
		None => None,
	};
	let arg = tg::watch::list::Arg {
		cursor: args.cursor,
		limit: args.limit,
		path,
	};
	let output = if args.all {
		client.list_all_watches(arg).await
	} else {
		client.list_watches(arg).await
	}
	.map_err(|error| tg::error!(!error, "failed to list the watches"))?;

	// Print the output.
	args.output.apply_list(&mut args.print, &output)?;
	cli.print_resources(&output.items, args.print, &["id", "path"])
		.await?;
	if !args.output.verbose
		&& let Some(cursor) = output.cursor
	{
		cli.print_info_message(&format!("Next cursor: {cursor}"));
	}

	Ok(())
}
