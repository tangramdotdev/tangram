use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Wait for a process to finish or a sandbox to be destroyed.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub locations: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	pub reference: tg::Reference,

	#[usage(flatten)]
	pub selection: tangram_cli_core::print::selection::wait::Args,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

	args.locations.set_from_reference_if_unset(&args.reference);
	let reference = args.locations.apply_to_reference(&args.reference);
	let locations = args.locations;
	let referent = tangram_cli_reference::resolve_with_follow(cli, &reference).await?;
	let id = match referent.node {
		tg::resolve::Edge::Id(id) => id,
		tg::resolve::Edge::Pointer(_) => {
			return Err(tg::error!("expected a process or sandbox"));
		},
	};
	match id.kind() {
		tg::id::Kind::Process => {
			tangram_cli_core::print::selection::process_wait::Args::default()
				.apply(&mut args.print)?;
			let process = tg::Referent::new(id.try_into()?, referent.options);
			let options = tangram_cli_process::wait::Options {
				locations,
				print: args.print,
			};
			tangram_cli_process::wait::run_inner(cli, process, options).await?;
		},
		tg::id::Kind::Sandbox => {
			tangram_cli_core::print::selection::sandbox_wait::Args::default()
				.apply(&mut args.print)?;
			let sandbox = tg::Referent::new(id.try_into()?, referent.options);
			let sandbox = tg::Sandbox::with_referent(sandbox);
			let options = tangram_cli_sandbox::wait::Options {
				locations,
				print: args.print,
			};
			tangram_cli_sandbox::wait::run_inner(cli, sandbox, options).await?;
		},
		_ => return Err(tg::error!(%id, "expected a process or sandbox")),
	}
	Ok(())
}
