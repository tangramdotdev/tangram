use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// List processes.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Fetch all pages.
	#[usage(long)]
	pub all: bool,

	/// List processes with any status.
	#[usage(long, conflicts = "--status")]
	pub any_status: bool,

	/// List the processes created by this principal. This defaults to the current principal when no owner is given.
	#[usage(conflicts = ["--owner", "--user", "--group", "--organization"], long)]
	pub creator: Option<tg::principal::Selector>,

	/// Continue from this cursor.
	#[usage(long)]
	pub cursor: Option<String>,

	/// The maximum number of entries per page (default: 100, maximum: 1000).
	#[usage(long)]
	pub limit: Option<u64>,

	#[usage(flatten)]
	pub locations: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub output: tangram_cli_core::print::OutputOptions,

	#[usage(flatten)]
	pub owner: tangram_cli_sandbox::Owner,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(flatten)]
	pub selection: tangram_cli_core::print::selection::processes::Args,

	/// List processes with this status. Defaults to started.
	#[usage(long)]
	pub status: Option<tg::process::Status>,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;
	let expand = args.print.selection.expand();

	let client = cli.client().await?;
	let creator = tangram_cli_sandbox::resolve_creator(&client, args.creator).await?;
	let owner = tangram_cli_sandbox::resolve_owner(&client, &args.owner).await?;
	let status = if args.any_status {
		Some(tg::Filter::Any)
	} else {
		args.status.map(tg::Filter::Exact)
	};
	let arg = tg::process::list::Arg {
		creator,
		cursor: args.cursor,
		expand,
		limit: args.limit,
		location: args.locations.get(),
		owner,
		status,
	};
	let output = if args.all {
		client.list_all_processes(arg).await
	} else {
		client.list_processes(arg).await
	}
	.map_err(|error| tg::error!(!error, "failed to list the processes"))?;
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
