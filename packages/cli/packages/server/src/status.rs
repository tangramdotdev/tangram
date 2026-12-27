use {
	tangram_cli_core::{
		Cli,
		client::is_local,
		print::{
			Cell,
			record::{self, Record},
		},
		server::LockState,
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Get the server's status.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub fields: Fields,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,
}

tangram_cli_core::fields!(manager, pid, status);

#[derive(Clone, Debug, deser::Serialize)]
pub struct Output {
	#[deser(skip_serializing_if = Option::is_none)]
	pub manager: Option<tg::server::Manager>,

	#[deser(skip_serializing_if = Option::is_none)]
	pub pid: Option<u32>,

	pub status: Status,
}

#[derive(Clone, Copy, Debug, deser::Serialize)]
#[deser(rename_all = "snake_case")]
pub enum Status {
	/// The server is accepting connections.
	Started,

	/// No server is running.
	Stopped,

	/// A process holds the lock in the server's directory, but no server is accepting connections, because a server is starting or stopping, or the directory is being cleaned.
	Unavailable,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.fields.apply(&mut args.print)?;

	// Get the status.
	let client = cli.create_client()?;
	let started = client.connect().await.is_ok();

	// Read the manager and the pid from the lock file if a process holds its lock and this user may read it, and fall back to the manager that the config declares. Omit both if a URL was given, because the server at the URL may not be the one in the directory.
	let has_url = cli.args.url.is_some();
	let state = if !has_url && (started || is_local(&client)) {
		cli.try_get_server_lock_state()?
	} else {
		None
	};
	let status = match &state {
		_ if started => Status::Started,
		Some(LockState::Held(_)) => Status::Unavailable,
		Some(LockState::Released) | None => Status::Stopped,
	};
	let lock = state.and_then(LockState::lock);

	// Print the output.
	let manager = lock
		.as_ref()
		.and_then(|lock| lock.manager)
		.or_else(|| cli.server_manager().filter(|_| !has_url));
	let pid = lock.as_ref().map(|lock| lock.pid);
	let output = Output {
		manager,
		pid,
		status,
	};
	cli.print_record(&output, args.print).await?;

	Ok(())
}

impl Record for Output {
	fn fields(&self, _pretty: bool) -> tg::Result<record::Fields> {
		let mut fields = record::Fields::new();
		if let Some(manager) = self.manager {
			fields.insert("manager", Cell::text(manager));
		}
		if let Some(pid) = self.pid {
			fields.insert("pid", Cell::number(pid));
		}
		let status = match self.status {
			Status::Started => Cell::info("started"),
			Status::Stopped => Cell::muted("stopped"),
			Status::Unavailable => Cell::muted("unavailable"),
		};
		fields.insert("status", status);
		Ok(fields)
	}
}
