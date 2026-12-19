use {
	futures::{StreamExt as _, TryStreamExt as _},
	serde_with::serde_as,
	std::time::Duration,
	tangram_cli_core::{
		Cli,
		print::{Cell, Row},
	},
	tangram_client::prelude::*,
	tangram_util::serde::SeekFromNumberOrString,
	usage_rs as usage,
};

/// Get a process's children.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub options: Options,

	pub reference: tg::Reference,

	#[usage(flatten)]
	pub selection: tangram_cli_core::print::selection::children::Args,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Options {
	#[usage(long)]
	pub length: Option<u64>,

	#[usage(flatten)]
	pub locations: tangram_cli_core::location::Args,

	#[usage(long, value_parser = parse_seek_from)]
	pub position: Option<std::io::SeekFrom>,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(long)]
	pub size: Option<u64>,

	#[usage(flatten)]
	pub timeout: Timeout,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Timeout {
	#[usage(
		long = "timeout",
		overrides = "--no-timeout",
		value_name = "DURATION",
		value_parser = humantime::parse_duration,
	)]
	pub timeout: Option<Duration>,

	#[usage(long = "no-timeout", overrides = "--timeout")]
	pub no_timeout: bool,
}

#[serde_as]
#[derive(serde::Deserialize)]
struct PositionArg {
	#[serde_as(as = "SeekFromNumberOrString")]
	position: std::io::SeekFrom,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.options.print)?;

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
	let process = tg::Process::<tg::Value>::with_referent(process);
	let options_ = tg::process::children::get::Options {
		length: options.length,
		location,
		position: options.position,
		size: options.size,
		timeout: options.timeout.get(),
	};

	let stream = process
		.children_with_instance(&client, options_)
		.await
		.map_err(|error| tg::error!(!error, %id, "failed to get the process children"))?
		.map_ok(move |child| tg::process::data::Child::from(&child));
	if options.print.selection.is_explicit() {
		cli.print_stream(
			stream.boxed(),
			options.print,
			[("ID", 58), ("Cached", 6), ("Location", 24), ("Name", 24)],
			|child| {
				Row::new([
					Cell::id(&child.id),
					Cell::boolean(child.cached),
					child.location.as_ref().map_or_else(Cell::empty, Cell::text),
					name(&child.name),
				])
			},
		)
		.await?;
		return Ok(());
	}
	cli.print_stream(
		stream.boxed(),
		options.print,
		[("ID", 58), ("Cached", 6)],
		|child| Row::new([Cell::id(&child.id), Cell::boolean(child.cached)]),
	)
	.await?;
	Ok(())
}

impl Timeout {
	fn get(&self) -> Option<Duration> {
		if self.no_timeout {
			None
		} else {
			self.timeout.or(Some(Duration::ZERO))
		}
	}
}

fn name(name: &tg::process::Name) -> Cell {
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

fn parse_seek_from(value: &str) -> Result<std::io::SeekFrom, String> {
	let value = serde_json::json!({ "position": value });
	let position = serde_json::from_value::<PositionArg>(value)
		.map_err(|error| format!("failed to parse the position: {error}"))?;
	Ok(position.position)
}
