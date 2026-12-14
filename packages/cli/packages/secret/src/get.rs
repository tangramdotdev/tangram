use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Get a secret's metadata, without its value or its checksum.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// The checksum that the value must match, which allows the get without network access.
	#[usage(long)]
	pub checksum: Option<tg::Checksum>,

	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	pub secret: tg::Referent<tg::secret::Selector>,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let arg = tg::secret::get::Arg {
		checksum: args.checksum,
		location: args.location.get_for_options(&args.secret),
		tokens: args.secret.options.tokens,
	};
	let output = client
		.try_get_secret(&args.secret.node, arg)
		.await
		.map_err(
			|error| tg::error!(!error, secret = %args.secret.node, "failed to get the secret"),
		)?
		.ok_or_else(|| tg::error!(secret = %args.secret.node, "failed to find the secret"))?;
	cli.print_table(&output.data, args.print, |data| Ok(render(data)))
		.await?;
	Ok(())
}

#[must_use]
pub fn render(data: &tg::secret::Data) -> Table {
	Table::record([
		("ID", Cell::id(&data.id)),
		("Name", Cell::text(&data.name)),
		("Specifier", Cell::text(&data.specifier)),
		(
			"Parent",
			data.parent.as_ref().map_or_else(Cell::empty, Cell::id),
		),
	])
}
