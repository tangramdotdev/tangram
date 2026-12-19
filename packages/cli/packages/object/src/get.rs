use {
	tangram_cli_core::Cli, tangram_client::prelude::*, tokio::io::AsyncWriteExt as _,
	usage_rs as usage,
};

/// Get an object.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub options: Options,

	/// The object to print.
	pub reference: tg::Reference,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Options {
	/// Get the object's availability.
	#[usage(long)]
	pub availability: bool,

	/// Get the object's raw bytes.
	#[usage(long)]
	pub bytes: bool,

	#[usage(flatten)]
	pub locations: tangram_cli_core::location::Args,

	/// Get the object's metadata.
	#[usage(long)]
	pub metadata: bool,

	#[usage(flatten)]
	pub output: tangram_cli_core::print::OutputOptions,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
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
	mut options: Options,
) -> tg::Result<()> {
	let client = cli.client().await?;
	let id = object.node.clone();
	let location = options.locations.get_for_options(&object);

	if options.bytes && options.output.verbose {
		return Err(tg::error!("cannot combine --bytes and --verbose"));
	}
	if options.bytes || options.output.verbose {
		let arg = tg::object::get::Arg {
			ancestors: Vec::new(),
			availability: options.availability,
			location: location.clone(),
			metadata: options.metadata,
		};
		let output = client
			.try_get_object(&id, arg)
			.await
			.map_err(|error| tg::error!(!error, %id, "failed to get the object"))?
			.ok_or_else(|| tg::error!(%id, "failed to find the object"))?;
		if options.output.verbose {
			cli.print_record(&output, options.print).await?;
			return Ok(());
		}
		if let Some(metadata) = output.metadata {
			let metadata = serde_json::to_string(&metadata)
				.map_err(|error| tg::error!(!error, "failed to serialize the metadata"))?;
			cli.print_info_message(&metadata);
		}
		if let Some(availability) = output.availability {
			let availability = serde_json::to_string(&availability)
				.map_err(|error| tg::error!(!error, "failed to serialize the availability"))?;
			cli.print_info_message(&availability);
		}
		tokio::io::stdout()
			.write_all(&output.bytes)
			.await
			.map_err(|error| tg::error!(!error, "failed to write to stdout"))?;
		return Ok(());
	}
	let object = tg::Object::with_id(object.node);
	options
		.print
		.depth
		.get_or_insert(tangram_cli_core::print::Depth::Finite(1));
	if options.metadata {
		let options_ = tg::object::metadata::Options {
			location: location.clone(),
		};
		let metadata = object
			.metadata_with_instance(&client, options_)
			.await
			.map_err(|error| tg::error!(!error, %id, "failed to get the object metadata"))?;
		let metadata = serde_json::to_string(&metadata)
			.map_err(|error| tg::error!(!error, "failed to serialize the metadata"))?;
		cli.print_info_message(&metadata);
	}
	if options.availability {
		let options_ = tg::object::availability::Options {
			location: location.clone(),
		};
		let availability = object
			.availability_with_instance(&client, options_)
			.await
			.map_err(|error| tg::error!(!error, %id, "failed to get the object's availability"))?;
		let availability = serde_json::to_string(&availability)
			.map_err(|error| tg::error!(!error, "failed to serialize the availability"))?;
		cli.print_info_message(&availability);
	}
	let value = tg::Value::Object(object);
	cli.print_value(&value, options.print, options.locations.get())
		.await?;
	Ok(())
}
