use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Row, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// List organization members.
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

	pub organization: tg::Referent<tg::organization::Selector>,

	#[usage(flatten)]
	pub output: tangram_cli_core::print::OutputOptions,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(flatten)]
	pub selection: tangram_cli_core::print::selection::members::Args,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

	// List the organization members.
	let client = cli.client().await?;
	let arg = tg::organization::members::list::Arg {
		cursor: args.cursor,
		limit: args.limit,
		location: args.location.get_for_options(&args.organization),
	};
	let output = if args.all {
		client
			.list_all_organization_members(&args.organization.node, arg)
			.await
	} else {
		client
			.list_organization_members(&args.organization.node, arg)
			.await
	}
	.map_err(|error| tg::error!(!error, "failed to list the organization members"))?;

	// Print the output.
	args.output.apply_list(&mut args.print, &output)?;
	cli.print_table(&output.items, args.print, |items| {
		let mut table = Table::new(["Member"]);
		for member in items {
			table.push(Row::new([Cell::id(member)]));
		}
		Ok(table)
	})
	.await?;
	if !args.output.verbose
		&& let Some(cursor) = output.cursor
	{
		cli.print_info_message(&format!("Next cursor: {cursor}"));
	}
	Ok(())
}
