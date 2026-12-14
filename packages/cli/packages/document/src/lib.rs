use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Row, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Document a package.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	/// If this flag is set, the lock will not be updated.
	#[usage(long)]
	pub locked: bool,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(default = ".")]
	pub reference: tg::Reference,

	/// Generate the documentation for the runtime.
	#[usage(long)]
	pub runtime: bool,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;

	// Get the module.
	let module = if args.runtime {
		tg::module::Data {
			kind: tg::module::Kind::TypeScriptDeclaration,
			referent: tg::Referent::with_node(tg::module::data::Source::Path(
				"tangram.d.ts".into(),
			)),
		}
	} else {
		tangram_cli_reference::get_module(cli, &args.reference)
			.await?
			.to_data()
	};

	// Document the module.
	let arg = tg::document::Arg {
		location: args.location.get(),
		module,
	};
	let output = client
		.document(arg)
		.await
		.map_err(|error| tg::error!(!error, "failed to get the document"))?;

	// Print the document.
	cli.print_table(&output, args.print, |output| {
		let mut table = Table::new(["Export", "Declarations"]);
		for (name, declarations) in &output.exports {
			table.push(Row::new([
				Cell::text(name),
				Cell::number(declarations.len()),
			]));
		}
		Ok(table)
	})
	.await?;

	Ok(())
}
