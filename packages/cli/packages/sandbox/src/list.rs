use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Row, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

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

	/// Return each of the sandboxes with its data instead of a reference.
	#[usage(long)]
	pub expand: bool,

	/// The maximum number of entries per page (default: 100, maximum: 1000).
	#[usage(long)]
	pub limit: Option<u64>,

	#[usage(flatten)]
	pub locations: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub output: tangram_cli_core::print::OutputOptions,

	#[usage(flatten)]
	pub owner: crate::Owner,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	/// List sandboxes with this status. Defaults to started.
	#[usage(long)]
	pub status: Option<tg::sandbox::Status>,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let creator = crate::resolve_creator(&client, args.creator).await?;
	let owner = crate::resolve_owner(&client, &args.owner).await?;
	let status = if args.any_status {
		Some(tg::Filter::Any)
	} else {
		args.status.map(tg::Filter::Exact)
	};
	let arg = tg::sandbox::list::Arg {
		creator,
		cursor: args.cursor,
		expand: args.expand,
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
	if args.output.verbose {
		cli.print_table(&output, args.print, Table::fields).await?;
	} else {
		cli.print_table(&output.data, args.print, |items| {
			let mut table = if args.expand {
				Table::new(["ID", "Status", "Boot", "Owner", "Hostname"])
			} else {
				Table::new(["ID"])
			};
			for item in items {
				match item {
					tg::Either::Left(output) => {
						let data = &output.data;
						table.push(Row::new([
							Cell::id(&data.id),
							crate::print::status(data.status),
							Cell::number(data.boot),
							Cell::text(&data.owner),
							data.hostname.as_ref().map_or_else(Cell::empty, Cell::text),
						]));
					},
					tg::Either::Right(reference) => {
						table.push(Row::new([Cell::id(&reference.node)]));
					},
				}
			}
			Ok(table)
		})
		.await?;
		if let Some(cursor) = output.cursor {
			cli.print_info_message(&format!("Next cursor: {cursor}"));
		}
	}
	Ok(())
}
