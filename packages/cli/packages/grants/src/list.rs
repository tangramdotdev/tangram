use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// List grants.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Fetch all pages.
	#[usage(long)]
	pub all: bool,

	/// Supply an ancestor for verification. Repeat in order from the root to the resource's parent.
	#[usage(long = "ancestor", requires = "--resource", value_name = "ID")]
	pub ancestors: Vec<tg::Id>,

	#[usage(flatten)]
	pub columns: Columns,

	/// Continue from this cursor.
	#[usage(long)]
	pub cursor: Option<String>,

	/// The maximum number of entries per page (default: 100, maximum: 1000).
	#[usage(long)]
	pub limit: Option<u64>,

	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	/// List the grants on this resource.
	#[usage(long)]
	pub resource: Option<tg::Selector<tg::Id>>,

	/// List the grants held by this subject.
	#[usage(conflicts = "--resource", long)]
	pub subject: Option<tg::authorization::subject::Selector>,
}

tangram_cli_core::columns!(
	id, created_at, creator, permissions, resource, subject, location;
	payload: Some("data")
);

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.columns.apply(&mut args.print)?;

	// List the grants.
	let client = cli.client().await?;
	let subject = args.subject.is_some();
	args.print.pagination.previous = args.cursor.is_some();
	let arg = tg::grant::list::Arg {
		cursor: args.cursor,
		limit: args.limit,
		location: args.location.get(),
		resource: args
			.resource
			.map(|node| tg::node::Arg::new(node, args.ancestors)),
		subject: args.subject,
	};
	let output = if args.all {
		client.list_all_grants(arg).await
	} else {
		client.list_grants(arg).await
	}
	.map_err(|error| tg::error!(!error, "failed to list the grants"))?;
	let output = output.ok_or_else(|| {
		if subject {
			tg::error!("failed to find the subject")
		} else {
			tg::error!("failed to find the resource, or to prove permission to it")
		}
	})?;

	// Print the output.
	if args.print.raw {
		return Cli::print_raw(&output).await;
	}
	args.print.pagination.next = output.cursor.is_some();
	cli.print_resources(&output.items, args.print, &["id"])
		.await?;
	Ok(())
}
