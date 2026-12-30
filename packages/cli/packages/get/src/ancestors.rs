use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Row, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// List ancestor paths in one index, defaulting to the local server.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Resume after a path of comma-separated IDs, root first.
	#[usage(long, delimiter = ',')]
	pub after: Vec<tg::Id>,

	/// Fetch all pages.
	#[usage(long)]
	pub all: bool,

	#[usage(flatten)]
	pub columns: Columns,

	/// The maximum number of levels to walk. Use 1 for immediate parents. A depth limit can omit paths if proving read access requires an ancestor beyond the limit.
	#[usage(long)]
	pub depth: Option<u32>,

	pub id: tg::Id,

	/// The maximum number of paths per page.
	#[usage(long)]
	pub limit: Option<u64>,

	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	/// Return paths to the first ancestor of this kind on each branch.
	#[usage(long)]
	pub until: Option<tg::id::Kind>,

	/// With --until process, only include processes indexed at this remote.
	#[usage(long)]
	pub until_remote: Option<String>,
}

tangram_cli_core::columns!(path; scalar: true);

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.columns.apply(&mut args.print)?;
	args.print.pagination.previous = !args.after.is_empty();

	// Read the requested pages.
	let client = cli.client().await?;
	let mut arg = tg::ancestors::Arg {
		after: args.after,
		depth: args.depth,
		limit: args.limit,
		location: args.location.get(),
		until: args.until,
		until_remote: args.until_remote,
	};
	let mut output = client.ancestors(&args.id, arg.clone()).await?;
	if args.all {
		while let Some(after) = output.next.take() {
			arg.after = after;
			let page = client.ancestors(&args.id, arg.clone()).await?;
			output.paths.extend(page.paths);
			output.next = page.next;
		}
	}

	// Print the paths.
	if args.print.raw {
		return Cli::print_raw(&output).await;
	}
	args.print.pagination.next = output.next.is_some();
	cli.print_table(&output.paths, args.print, |paths| {
		let mut table = Table::new(["Path"]);
		for path in paths {
			let path = path
				.iter()
				.map(ToString::to_string)
				.collect::<Vec<_>>()
				.join(",");
			table.push(Row::new([Cell::text(path)]));
		}
		Ok(table)
	})
	.await?;

	Ok(())
}
