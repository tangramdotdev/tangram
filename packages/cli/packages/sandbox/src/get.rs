use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Get a sandbox.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Only use cached remote results. Do not fetch from remotes.
	#[usage(long)]
	pub cached: bool,

	#[usage(flatten)]
	pub locations: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	pub sandbox: tg::Referent<tg::sandbox::Id>,

	#[usage(flatten)]
	pub time_to_live: tangram_cli_reference::TimeToLive,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let location = args.locations.get_for_options(&args.sandbox);
	let id = args.sandbox.node;
	let entry = tg::sandbox::Options {
		location,
		tokens: args.sandbox.options.tokens,
		..Default::default()
	};
	let sandbox = tg::Sandbox::new(id.clone(), entry);
	let options = tg::sandbox::get::Options {
		cached: args.cached,
		time_to_live: args.time_to_live.get(),
	};
	let output = sandbox
		.try_get_with_instance(&client, options)
		.await
		.map_err(|error| tg::error!(!error, sandbox = %id, "failed to get the sandbox"))?
		.ok_or_else(|| tg::error!(sandbox = %id, "failed to find the sandbox"))?;
	cli.print_table(output.as_ref(), args.print, |output| Ok(render(output)))
		.await?;
	Ok(())
}

fn render(output: &tg::sandbox::get::Output) -> Table {
	let data = &output.data;
	Table::record([
		("ID", Cell::id(&data.id)),
		("Status", crate::print::status(data.status)),
		("Boot", Cell::number(data.boot)),
		("Owner", Cell::text(&data.owner)),
		(
			"Hostname",
			data.hostname.as_ref().map_or_else(Cell::empty, Cell::text),
		),
		(
			"Stopped",
			data.stopped_at.map_or_else(Cell::empty, Cell::timestamp),
		),
		(
			"Expires",
			data.expires_at.map_or_else(Cell::empty, Cell::timestamp),
		),
		(
			"TTL",
			data.time_to_live.map_or_else(Cell::empty, Cell::duration),
		),
	])
}
