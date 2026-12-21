use {
	futures::{StreamExt as _, TryStreamExt as _},
	tangram_cli_core::{
		Cli,
		print::{Cell, Row, stream::Options},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Get a sandbox's processes.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub options: Options,

	pub sandbox: tg::Referent<tg::sandbox::Id>,

	#[usage(flatten)]
	pub selection: Columns,
}

tangram_cli_core::columns!(id; scalar: true);

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.options.print)?;
	let client = cli.client().await?;
	let options = args.options;
	let location = options.locations.get_for_options(&args.sandbox);
	let id = args.sandbox.node;
	let arg = tg::sandbox::processes::get::Arg {
		length: options.length,
		location,
		position: options.position,
		size: options.size,
		timeout: options.timeout.get(),
	};
	let stream = client
		.get_sandbox_processes(&id, arg)
		.await
		.map_err(|error| tg::error!(!error, %id, "failed to get the sandbox processes"))?;
	if options.print.raw {
		return Cli::print_raw_stream(stream).await;
	}
	let stream = stream
		.map_ok(|chunk| futures::stream::iter(chunk.data.into_iter().map(Ok)))
		.try_flatten();
	cli.print_stream(stream.boxed(), options.print, [("id", 58)], |id| {
		Row::new([Cell::id(id)])
	})
	.await?;
	Ok(())
}
