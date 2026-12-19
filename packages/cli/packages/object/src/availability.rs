use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Get an object's availability.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub options: Options,

	pub reference: tg::Reference,

	#[usage(flatten)]
	pub selection: tangram_cli_core::print::selection::subtree::Args,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Options {
	#[usage(flatten)]
	pub locations: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.options.print)?;

	let mut options = args.options;
	options
		.locations
		.set_from_reference_if_unset(&args.reference);
	let object = tangram_cli_reference::resolve_object_with_locations(
		cli,
		&args.reference,
		&options.locations,
	)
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
	let object = tg::Object::with_id(object.node);
	let options_ = tg::object::availability::Options { location };
	let output = object
		.availability_with_instance(&client, options_)
		.await
		.map_err(|error| tg::error!(!error, %id, "failed to get the object's availability"))?;
	cli.print_record(&output, options.print).await?;
	Ok(())
}
