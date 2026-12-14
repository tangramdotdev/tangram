use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Get the server's health.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(long, delimiter = ',')]
	pub fields: Option<Vec<String>>,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let arg = tg::health::Arg {
		fields: args.fields,
	};
	let output = client
		.health(arg)
		.await
		.map_err(|error| tg::error!(!error, "failed to get the health"))?;
	cli.print_table(&output, args.print, |data| {
		let mut fields = Vec::new();
		if let Some(version) = &data.version {
			fields.push(("Version", Cell::text(version)));
		}
		if let Some(database) = &data.database {
			fields.push((
				"Available connections",
				Cell::number(database.available_connections),
			));
		}
		if let Some(processes) = &data.processes {
			if let Some(capacity) = &processes.capacity {
				fields.push((
					"Available sandboxes",
					Cell::number(capacity.available.sandboxes),
				));
				fields.push(("Total sandboxes", Cell::number(capacity.total.sandboxes)));
			}
			fields.push(("Started processes", Cell::number(processes.started)));
		}
		if let Some(diagnostics) = &data.diagnostics {
			fields.push(("Diagnostics", Cell::number(diagnostics.len())));
			for diagnostic in diagnostics {
				fields.push(("Message", Cell::text(&diagnostic.message)));
			}
		}
		Ok(Table::record(fields))
	})
	.await?;
	Ok(())
}
