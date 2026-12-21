use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// List sandboxes.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Fetch all pages.
	#[usage(long)]
	pub all: bool,

	/// List sandboxes with any status.
	#[usage(long, conflicts = "--status")]
	pub any_status: bool,

	/// List the sandboxes created by this principal. This defaults to the current principal when no owner is given.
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
	pub owner: crate::Owner,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(flatten)]
	pub selection: Columns,

	/// List sandboxes with this status. Defaults to started.
	#[usage(long)]
	pub status: Option<tg::sandbox::Status>,
}

tangram_cli_core::columns!(
	id,
	allocation,
	boot,
	cpu,
	creator,
	error,
	expires_at,
	hostname,
	memory,
	mounts,
	network,
	owner,
	status,
	stopped_at,
	storage,
	time_to_live,
	time_to_stop,
	usage,
	location;
	payload: Some("data")
);

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

	let client = cli.client().await?;
	let creator = crate::resolve_creator(&client, args.creator).await?;
	let owner = crate::resolve_owner(&client, &args.owner).await?;
	let status = if args.any_status {
		Some(tg::Filter::Any)
	} else {
		args.status.map(tg::Filter::Exact)
	};
	args.print.pagination.previous = args.cursor.is_some();
	let arg = tg::sandbox::list::Arg {
		creator,
		cursor: args.cursor,
		limit: args.limit,
		location: args.locations.get(),
		owner,
		status,
	};
	let output = if args.all {
		client.list_all_sandboxes(arg).await
	} else {
		client.list_sandboxes(arg).await
	}
	.map_err(|error| tg::error!(!error, "failed to list the sandboxes"))?;
	if args.print.raw {
		return Cli::print_raw(&output).await;
	}
	args.print.pagination.next = output.cursor.is_some();
	cli.print_resources(&output.items, args.print, &["id"])
		.await?;
	Ok(())
}
