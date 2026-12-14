use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Get the server's status.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct Output {
	#[serde(skip_serializing_if = "Option::is_none")]
	pub manager: Option<tg::server::Manager>,

	#[serde(skip_serializing_if = "Option::is_none")]
	pub pid: Option<u32>,

	pub status: Status,
}

#[derive(Clone, Copy, Debug, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
	Started,
	Stopped,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	// Get the status.
	let client = cli.create_client()?;
	let status = if client.connect().await.is_ok() {
		Status::Started
	} else {
		Status::Stopped
	};

	// Read the manager and the pid from the lock file of a started server if this user may read it, and fall back to the manager that the config declares.
	let lock = match status {
		Status::Started => cli.try_read_server_lock_if_readable().await?,
		Status::Stopped => None,
	};

	// Print the output.
	let manager = lock
		.as_ref()
		.and_then(|lock| lock.manager)
		.or_else(|| cli.server_manager());
	let pid = lock.as_ref().map(|lock| lock.pid);
	let output = Output {
		manager,
		pid,
		status,
	};
	cli.print_table(&output, args.print, |data| {
		Ok(Table::record([
			(
				"Status",
				match data.status {
					Status::Started => Cell::info("started"),
					Status::Stopped => Cell::muted("stopped"),
				},
			),
			("PID", data.pid.map_or_else(Cell::empty, Cell::number)),
			("Manager", data.manager.map_or_else(Cell::empty, Cell::text)),
		]))
	})
	.await?;

	Ok(())
}
