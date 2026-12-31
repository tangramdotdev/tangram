use {
	tangram_cli_core::{Cli, print},
	tangram_client::prelude::*,
	tokio::io::AsyncWriteExt as _,
	usage_rs as usage,
};

/// Print an object as TGON, its serialized bytes, or the complete client response.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Get the object's availability.
	#[usage(long, requires = "--raw")]
	pub availability: bool,

	#[usage(flatten)]
	pub locations: tangram_cli_core::location::Args,

	/// Get the object's metadata.
	#[usage(long, requires = "--raw")]
	pub metadata: bool,

	#[usage(flatten)]
	pub print: print::ObjectOptions,

	/// The object to print.
	pub reference: tg::Reference,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.locations.set_from_reference_if_unset(&args.reference);
	let object =
		tangram_cli_reference::resolve_object_with_locations(cli, &args.reference, &args.locations)
			.await?;

	let client = cli.client().await?;
	let location = args.locations.get_for_options(&object);
	let id = &object.node;
	let arg = tg::object::get::Arg {
		ancestors: object.options.ancestors.clone(),
		availability: args.availability,
		location: location.clone(),
		metadata: args.metadata,
	};
	let output = client
		.try_get_object(id, arg)
		.await
		.map_err(|error| tg::error!(!error, %id, "failed to get the object"))?
		.ok_or_else(
			|| tg::error!(%id, "failed to find the object, or to prove permission to it"),
		)?;
	print_output(cli, object, output, location, args.print).await
}

pub async fn print_output(
	cli: &mut Cli,
	object: tg::Referent<tg::object::Id>,
	output: tg::object::get::Output,
	location: Option<tg::location::Arg>,
	options: print::ObjectOptions,
) -> tg::Result<()> {
	if options.raw {
		return Cli::print_raw(&output).await;
	}
	if options.object.bytes {
		tokio::io::stdout()
			.write_all(&output.bytes)
			.await
			.map_err(|error| tg::error!(!error, "failed to write to stdout"))?;
		return Ok(());
	}
	let object = tg::Object::with_referent(object);
	object.state().load_output(output)?;
	let print = options.into_value_options(&object);
	let value = tg::Value::Object(object);
	cli.print_value(&value, print, location).await?;
	Ok(())
}
