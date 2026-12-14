use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Row, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// List remotes.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Fetch all pages.
	#[usage(long)]
	pub all: bool,

	/// Continue from this cursor.
	#[usage(long)]
	pub cursor: Option<String>,

	/// Return each of the remotes with its data instead of a reference.
	#[usage(long)]
	pub expand: bool,

	/// The maximum number of entries per page (default: 100, maximum: 1000).
	#[usage(long)]
	pub limit: Option<u64>,

	#[usage(flatten)]
	pub output: tangram_cli_core::print::OutputOptions,

	#[usage(long)]
	pub principal: Option<tg::principal::Selector>,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	// List the remotes.
	let client = cli.client().await?;
	let arg = tg::remote::list::Arg {
		cursor: args.cursor,
		expand: args.expand,
		limit: args.limit,
		principal: args.principal,
	};
	let output = if args.all {
		client.list_all_remotes(arg).await
	} else {
		client.list_remotes(arg).await
	}
	.map_err(|error| tg::error!(!error, "failed to list the remotes"))?;

	// Print the output.
	if args.output.verbose {
		cli.print_table(&output, args.print, Table::fields).await?;
	} else {
		cli.print_table(&output.data, args.print, |items| {
			let mut table = if args.expand {
				Table::new(["ID", "Name", "URL", "Principal", "Trusted"])
			} else {
				Table::new(["ID"])
			};
			for item in items {
				match item {
					tg::Either::Left(output) => {
						let data = &output.data;
						table.push(Row::new([
							Cell::id(&data.id),
							Cell::text(&data.name),
							Cell::text(&data.url),
							Cell::text(&data.principal),
							Cell::boolean(data.trusted),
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
