use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Row, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// List runner tokens.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Fetch all pages.
	#[usage(long)]
	pub all: bool,

	/// Continue from this cursor.
	#[usage(long)]
	pub cursor: Option<String>,

	/// Return each of the runner tokens with its data instead of a reference.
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

	pub runner: tg::runner::Id,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	// List the runner tokens.
	let client = cli.client().await?;
	let arg = tg::runner::token::list::Arg {
		cursor: args.cursor,
		expand: args.expand,
		limit: args.limit,
		location: args.location.get(),
	};
	let output = if args.all {
		client.list_all_runner_tokens(&args.runner, arg).await
	} else {
		client.list_runner_tokens(&args.runner, arg).await
	}
	.map_err(|error| tg::error!(!error, "failed to list the runner tokens"))?;

	// Print the output.
	if args.output.verbose {
		cli.print_table(&output, args.print, Table::fields).await?;
	} else {
		cli.print_table(&output.data, args.print, |items| {
			let mut table = if args.expand {
				Table::new(["ID", "Created"])
			} else {
				Table::new(["ID"])
			};
			for item in items {
				match item {
					tg::Either::Left(output) => {
						let data = &output.data;
						table.push(Row::new([Cell::id(&data.id), Cell::age(data.created_at)]));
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
