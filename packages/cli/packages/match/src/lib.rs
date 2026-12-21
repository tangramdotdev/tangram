use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Match specifiers.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Fetch all pages.
	#[usage(long)]
	pub all: bool,

	/// Only use cached remote results. Do not fetch from remotes.
	#[usage(long)]
	pub cached: bool,

	/// Continue from this cursor.
	#[usage(long)]
	pub cursor: Option<String>,

	#[usage(flatten)]
	pub entries: tangram_cli_list::Entries,

	/// The maximum number of entries per page (default: 100, maximum: 1000).
	#[usage(long)]
	pub limit: Option<u64>,

	#[usage(flatten)]
	pub locations: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub output: tangram_cli_core::print::OutputOptions,

	pub pattern: tg::specifier::Pattern,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(long)]
	pub reverse: bool,

	#[usage(flatten)]
	pub selection: tangram_cli_core::print::selection::entries::Args,

	#[usage(flatten)]
	pub time_to_live: tangram_cli_list::TimeToLive,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

	let client = cli.client().await?;
	let arg = tg::match_::Arg {
		cached: args.cached,
		cursor: args.cursor,
		groups: args.entries.groups(),
		limit: args.limit,
		location: args.locations.get(),
		organizations: args.entries.organizations(),
		pattern: args.pattern.clone(),
		reverse: args.reverse,
		secrets: args.entries.secrets(),
		tags: args.entries.tags(),
		time_to_live: args.time_to_live.get(),
		users: args.entries.users(),
	};
	let output = if args.all {
		client.match_all(arg).await
	} else {
		client.match_(arg).await
	}
	.map_err(|error| tg::error!(!error, pattern = %args.pattern, "failed to match entries"))?;
	args.output.apply_list(&mut args.print, &output)?;
	cli.print_records(&output.items, args.print, &["specifier", "id", "target"])
		.await?;
	if !args.output.verbose
		&& let Some(cursor) = output.cursor
	{
		cli.print_info_message(&format!("Next cursor: {cursor}"));
	}

	Ok(())
}
