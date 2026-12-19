use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Get process or object metadata.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub locations: tangram_cli_core::location::Args,

	pub reference: tg::Reference,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(flatten)]
	pub selection: tangram_cli_core::print::selection::metadata::Args,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

	args.locations.set_from_reference_if_unset(&args.reference);
	let reference = args.locations.apply_to_reference(&args.reference);
	let locations = args.locations;
	let mut print = args.print;

	// Get the reference.
	let referent = tangram_cli_reference::resolve_with_follow(cli, &reference).await?;
	match referent.node {
		tg::resolve::Edge::Id(id) if id.kind() == tg::id::Kind::Process => {
			let process = tg::Referent::new(id.try_into()?, referent.options);
			let options = tangram_cli_process::metadata::Options { locations, print };
			tangram_cli_process::metadata::run_inner(cli, process, options).await?;
		},
		node => {
			tangram_cli_core::print::selection::object_metadata::Args::default()
				.apply(&mut print)?;
			let object = tg::Referent::new(node, referent.options)
				.into_graph_edge()?
				.try_map::<tg::object::Id, _>(|edge| {
					edge.try_unwrap_object()
						.map(|object| object.id())
						.map_err(|_| tg::error!("expected an object"))
				})?;
			let options = tangram_cli_object::metadata::Options { locations, print };
			tangram_cli_object::metadata::run_inner(cli, object, options).await?;
		},
	}

	Ok(())
}
