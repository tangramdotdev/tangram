use {std::time::Duration, tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Create a sandbox.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub arg: super::Options,

	#[usage(long = "host", value_name = "HOST")]
	pub host: Option<String>,

	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(flatten)]
	pub time_to_live: TimeToLive,

	#[usage(flatten)]
	pub time_to_stop: TimeToStop,

	/// Wait for the sandbox to start.
	#[usage(long = "wait")]
	pub wait: bool,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct TimeToLive {
	/// Keep the sandbox until it is destroyed.
	#[usage(
		alias = "no-ttl",
		long = "no-time-to-live",
		overrides = "--time-to-live"
	)]
	pub no_time_to_live: bool,

	/// The time that the sandbox may go unused before it is destroyed.
	#[usage(
		alias = "ttl",
		long = "time-to-live",
		overrides = "--no-time-to-live",
		value_name = "DURATION",
		value_parser = humantime::parse_duration,
	)]
	pub time_to_live: Option<Duration>,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct TimeToStop {
	/// Keep the sandbox running until it is stopped.
	#[usage(long = "no-time-to-stop", overrides = "--time-to-stop")]
	pub no_time_to_stop: bool,

	/// The time that the sandbox may run without processes before it is stopped.
	#[usage(
		long = "time-to-stop",
		overrides = "--no-time-to-stop",
		value_name = "DURATION",
		value_parser = humantime::parse_duration,
	)]
	pub time_to_stop: Option<Duration>,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	args.print.validate_referent()?;

	// Resolve the sandbox settings.
	let client = cli.client().await?;
	let cpu = crate::cpu(&args.arg);
	let ports = args.arg.ports;
	let network = crate::normalize_network(&args.arg.network, ports)?;
	let owner = crate::resolve_owner(&client, &args.arg.owner).await?;
	let time_to_live = args.time_to_live.get(client.arg().sandbox.time_to_live);
	let time_to_stop = args.time_to_stop.get(client.arg().sandbox.time_to_stop);

	// Create the sandbox.
	let arg = tg::sandbox::create::Arg {
		cpu,
		host: Some(args.host.unwrap_or_else(|| tg::host::current().to_owned())),
		hostname: args.arg.hostname,
		location: args.location.get(),
		memory: crate::resource(args.arg.memory_min, args.arg.memory),
		mounts: args.arg.mounts,
		network,
		owner,
		storage: crate::resource(args.arg.storage_min, args.arg.storage),
		time_to_live,
		time_to_stop,
		wait: args.wait,
	};
	let output = client
		.create_sandbox(arg)
		.await
		.map_err(|error| tg::error!(!error, "failed to create the sandbox"))?;

	// Print the sandbox referent.
	if args.print.raw {
		return Cli::print_raw(&output).await;
	}
	let options = tg::referent::Options {
		location: output.location,
		..Default::default()
	};
	let referent = tg::Referent::new(output.data.id, options);
	Cli::print_referent(&referent, &args.print)?;

	Ok(())
}

impl TimeToLive {
	fn get(&self, default: Option<Duration>) -> Option<Duration> {
		if self.no_time_to_live {
			None
		} else {
			self.time_to_live.or(default)
		}
	}
}

impl TimeToStop {
	fn get(&self, default: Option<Duration>) -> Option<Duration> {
		if self.no_time_to_stop {
			None
		} else {
			self.time_to_stop.or(default)
		}
	}
}
