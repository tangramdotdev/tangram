use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Row, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Get object metadata.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub options: Options,

	pub reference: tg::Reference,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Options {
	#[usage(flatten)]
	pub locations: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let mut options = args.options;
	options
		.locations
		.set_from_reference_if_unset(&args.reference);
	let object =
		tangram_cli_reference::get_object_with_locations(cli, &args.reference, &options.locations)
			.await?;
	run_inner(cli, object, options).await
}

pub async fn run_inner(
	cli: &mut Cli,
	object: tg::Referent<tg::object::Id>,
	options: Options,
) -> tg::Result<()> {
	let client = cli.client().await?;
	let id = object.node.clone();
	let location = options.locations.get_for_options(&object);
	let object = tg::Object::with_referent(object);
	let options_ = tg::object::metadata::Options { location };
	let output = object
		.metadata_with_instance(&client, options_)
		.await
		.map_err(|error| tg::error!(!error, %id, "failed to get the object metadata"))?;
	cli.print_table(&output, options.print, |data| {
		let mut table = Table::new(["Scope", "Count", "Depth", "Size", "Solvable", "Solved"]);
		let node = &data.node;
		let subtree = &data.subtree;
		table.push(Row::new([
			Cell::text("Node"),
			Cell::empty(),
			Cell::empty(),
			Cell::number(node.size),
			Cell::boolean(node.solvable),
			Cell::boolean(node.solved),
		]));
		table.push(Row::new([
			Cell::text("Subtree"),
			subtree.count.map_or_else(Cell::empty, Cell::number),
			subtree.depth.map_or_else(Cell::empty, Cell::number),
			subtree.size.map_or_else(Cell::empty, Cell::number),
			subtree.solvable.map_or_else(Cell::empty, Cell::boolean),
			subtree.solved.map_or_else(Cell::empty, Cell::boolean),
		]));
		Ok(table)
	})
	.await?;
	Ok(())
}
