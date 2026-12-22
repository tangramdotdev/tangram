use {
	tangram_cli_core::{Cli, print},
	tangram_client::prelude::*,
	tokio::io::AsyncWriteExt as _,
	usage_rs as usage,
};

/// Print an object as TGON, its serialized bytes, or the complete client response.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Print the object as TGON (the default).
	#[usage(long = "print", value_enum, value_name = "FORMAT", conflicts = ["--bytes", "--raw"])]
	pub format: Option<Format>,

	#[usage(flatten)]
	pub options: Options,

	/// The object to print.
	pub reference: tg::Reference,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Options {
	/// Get the object's availability.
	#[usage(long, requires = "--raw")]
	pub availability: bool,

	/// Include blob contents in TGON.
	#[usage(long)]
	pub blobs: bool,

	/// Write the serialized object bytes to stdout.
	#[usage(long, conflicts = ["--blobs", "--compact", "--depth", "--pretty", "--raw"])]
	pub bytes: bool,

	/// Set the depth of objects to load for TGON.
	#[usage(long)]
	pub depth: Option<print::Depth>,

	#[usage(flatten)]
	pub locations: tangram_cli_core::location::Args,

	/// Get the object's metadata.
	#[usage(long, requires = "--raw")]
	pub metadata: bool,

	/// Print the complete client response as JSON.
	#[usage(long, conflicts = ["--blobs", "--compact", "--depth", "--pretty"])]
	pub raw: bool,

	#[usage(flatten)]
	pub style: print::Style,
}

#[derive(Clone, Copy, Debug, usage::ValueEnum)]
pub enum Format {
	Tgon,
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
	options: Options,
) -> tg::Result<()> {
	let client = cli.client().await?;
	let location = options.locations.get_for_options(&object);
	let id = object.node;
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
	if options.raw {
		return Cli::print_raw(&output).await;
	}
	let print = print::ValueOptions {
		blobs: options.blobs,
		depth: options.depth,
		style: options.style,
		..Default::default()
	};
	print_output(cli, id, output, location, options.bytes, print).await
}

pub async fn print_output(
	cli: &mut Cli,
	id: tg::object::Id,
	output: tg::object::get::Output,
	location: Option<tg::location::Arg>,
	bytes: bool,
	mut print: print::ValueOptions,
) -> tg::Result<()> {
	if bytes {
		tokio::io::stdout()
			.write_all(&output.bytes)
			.await
			.map_err(|error| tg::error!(!error, "failed to write to stdout"))?;
		return Ok(());
	}
	let object = tg::Object::with_id(id);
	object.state().load_output(output)?;
	print.depth.get_or_insert(print::Depth::Finite(1));
	let value = tg::Value::Object(object);
	cli.print_value(&value, print, location).await?;
	Ok(())
}
