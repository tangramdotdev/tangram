use {
	futures::{StreamExt as _, TryStreamExt as _},
	tangram_cli_core::{
		Cli,
		print::{Cell, Row, stream::Options},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Get a process's children.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub columns: Columns,

	#[usage(flatten)]
	pub options: Options,

	pub reference: tg::Reference,
}

tangram_cli_core::columns!(id, cached, location, name; aliases: &[("id", &["process", "node"]), ("name", &["process", "name"])]);

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.columns.apply(&mut args.options.print)?;

	let mut options = args.options;
	options
		.locations
		.set_from_reference_if_unset(&args.reference);
	let process = tangram_cli_reference::resolve_process_with_locations(
		cli,
		&args.reference,
		&options.locations,
	)
	.await?;
	run_inner(cli, process, options).await
}

pub(crate) async fn run_inner(
	cli: &mut Cli,
	process: tg::Referent<tg::process::Id>,
	options: Options,
) -> tg::Result<()> {
	let client = cli.client().await?;
	let id = process.node.clone();
	let location = options.locations.get_for_options(&process);
	let arg = tg::process::children::get::Arg {
		length: options.length,
		location,
		position: options.position,
		size: options.size,
		timeout: options.timeout.get(),
	};

	let stream = client
		.get_process_children(&tg::Either::Right(id.clone()), arg)
		.await
		.map_err(|error| tg::error!(!error, %id, "failed to get the process children"))?;
	if options.print.raw {
		return Cli::print_raw_stream(stream).await;
	}
	let stream = stream
		.map_ok(|chunk| futures::stream::iter(chunk.data.into_iter().map(Ok)))
		.try_flatten();
	if options.print.selection.is_explicit() {
		cli.print_stream(
			stream.boxed(),
			options.print,
			[("id", 58), ("cached", 6), ("location", 24), ("name", 24)],
			|child| {
				Row::new([
					Cell::id(&child.process.node),
					Cell::boolean(child.cached),
					child.location.as_ref().map_or_else(Cell::empty, Cell::text),
					name(&child.process.name),
				])
			},
		)
		.await?;
		return Ok(());
	}
	cli.print_stream(
		stream.boxed(),
		options.print,
		[("id", 58), ("cached", 6)],
		|child| Row::new([Cell::id(&child.process.node), Cell::boolean(child.cached)]),
	)
	.await?;
	Ok(())
}

fn name(name: &tg::Name) -> Cell {
	if let Some(custom) = &name.custom {
		return Cell::text(custom);
	}
	if let Some(tag) = &name.tag {
		return Cell::text(tag);
	}
	if let Some(path) = &name.path {
		return Cell::text(path.display());
	}
	name.id.as_ref().map_or_else(Cell::empty, Cell::id)
}
