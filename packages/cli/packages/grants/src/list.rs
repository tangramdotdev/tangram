use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Row, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// List grants.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Fetch all pages.
	#[usage(long)]
	pub all: bool,

	/// Continue from this cursor.
	#[usage(long)]
	pub cursor: Option<String>,

	/// Return each of the grants with its data instead of a reference.
	#[usage(long)]
	pub expand: bool,

	/// The maximum number of entries per page (default: 100, maximum: 1000).
	#[usage(long)]
	pub limit: Option<u64>,

	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub output: tangram_cli_core::print::OutputOptions,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	/// List the grants on this resource.
	#[usage(long)]
	pub resource: Option<tg::Referent<tg::Selector<tg::Id>>>,

	/// List the grants held by this subject.
	#[usage(conflicts = "--resource", long)]
	pub subject: Option<tg::authorization::subject::Selector>,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	// List the grants.
	let client = cli.client().await?;
	let subject = args.subject.is_some();
	let arg = tg::grant::list::Arg {
		cursor: args.cursor,
		expand: args.expand,
		limit: args.limit,
		location: args
			.resource
			.as_ref()
			.and_then(|resource| args.location.get_for_options(resource))
			.or_else(|| args.location.get()),
		resource: args.resource,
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
			tg::error!("failed to find the resource")
		}
	})?;

	// Print the output.
	if args.output.verbose {
		cli.print_table(&output, args.print, Table::fields).await?;
	} else {
		cli.print_table(&output.data, args.print, |items| {
			let mut table = if args.expand {
				Table::new(["ID", "Subject", "Resource", "Permissions"])
			} else {
				Table::new(["ID"])
			};
			for item in items {
				match item {
					tg::Either::Left(output) => {
						let data = &output.data;
						table.push(Row::new([
							Cell::id(&data.id),
							Cell::text(&data.subject),
							Cell::id(&data.resource),
							Cell::text(data.permissions),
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
