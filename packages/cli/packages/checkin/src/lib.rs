use {
	std::{path::PathBuf, time::Duration},
	tangram_cli_core::Cli,
	tangram_client::prelude::*,
};

/// Check in an artifact.
#[derive(Clone, Debug, clap::Args)]
#[group(skip)]
pub struct Args {
	#[command(flatten)]
	pub options: Options,

	/// The path to check in.
	#[arg(default_value = ".", index = 1)]
	pub path: PathBuf,

	#[command(flatten)]
	pub print: tangram_cli_core::print::Options,

	/// Grant public read access.
	#[arg(long)]
	pub public: bool,

	#[arg(
		action = clap::ArgAction::Append,
		long = "update",
		num_args = 1..,
		short,
	)]
	pub updates: Option<Vec<tg::specifier::Pattern>>,
}

#[derive(Clone, Debug, Default, clap::Args)]
pub struct Options {
	#[command(flatten)]
	pub checkout_pointers: CheckoutPointers,

	/// Check in the artifact more quickly by allowing it to be destroyed.
	#[arg(id = "checkin.destructive", long = "destructive")]
	pub destructive: bool,

	/// Check in the artifact determnistically.
	#[arg(id = "checkin.deterministic", long = "deterministic")]
	pub deterministic: bool,

	#[command(flatten)]
	pub ignore: Ignore,

	#[command(flatten)]
	pub lock: Lock,

	/// If this flag is set, the lock will not be updated.
	#[arg(id = "checkin.locked", long = "locked")]
	pub locked: bool,

	/// Treat the provided path as the root path.
	#[arg(id = "checkin.root", long = "root")]
	pub root: bool,

	#[command(flatten)]
	pub solve: Solve,

	#[command(flatten)]
	pub source_dependencies: SourceDependencies,

	#[command(flatten)]
	pub tag_time_to_live: TagTimeToLive,

	#[command(flatten)]
	pub unsolved_dependencies: UnsolvedDependencies,

	#[command(flatten)]
	pub watch: Watch,
}

#[derive(Clone, Debug, Default, clap::Args)]
pub struct TagTimeToLive {
	#[arg(
		alias = "no-tag-ttl",
		id = "checkin.tag_time_to_live.no_tag_time_to_live",
		long = "no-tag-time-to-live",
		overrides_with = "checkin.tag_time_to_live.tag_time_to_live"
	)]
	pub no_tag_time_to_live: bool,
	#[arg(
		alias = "tag-ttl",
		id = "checkin.tag_time_to_live.tag_time_to_live",
		long = "tag-time-to-live",
		overrides_with = "checkin.tag_time_to_live.no_tag_time_to_live",
		value_name = "DURATION",
		value_parser = humantime::parse_duration,
	)]
	pub tag_time_to_live: Option<Duration>,
}

#[derive(Clone, Debug, Default, clap::Args)]
pub struct Solve {
	/// Whether to solve dependencies
	#[arg(
		default_missing_value = "true",
		id = "checkin.solve.solve",
		long = "solve",
		num_args = 0..=1,
		overrides_with = "checkin.solve.no_solve",
		require_equals = true,
		value_name = "BOOL",
	)]
	solve: Option<bool>,

	#[arg(
		default_missing_value = "true",
		id = "checkin.solve.no_solve",
		long = "no-solve",
		num_args = 0..=1,
		overrides_with = "checkin.solve.solve",
		require_equals = true,
		value_name = "BOOL",
	)]
	no_solve: Option<bool>,
}

#[derive(Clone, Debug, Default, clap::Args)]
pub struct Ignore {
	/// Whether to use ignore files.
	#[arg(
		default_missing_value = "true",
		id = "checkin.ignore.ignore",
		long = "ignore",
		num_args = 0..=1,
		overrides_with = "checkin.ignore.no_ignore",
		require_equals = true,
		value_name = "BOOL",
	)]
	ignore: Option<bool>,

	#[arg(
		default_missing_value = "true",
		id = "checkin.ignore.no_ignore",
		long = "no-ignore",
		num_args = 0..=1,
		overrides_with = "checkin.ignore.ignore",
		require_equals = true,
		value_name = "BOOL",
	)]
	no_ignore: Option<bool>,
}

#[derive(Clone, Debug, Default, clap::Args)]
pub struct SourceDependencies {
	/// Whether to use source dependencies.
	#[arg(
		default_missing_value = "true",
		id = "checkin.source_dependencies.source_dependencies",
		long = "source-dependencies",
		num_args = 0..=1,
		overrides_with = "checkin.source_dependencies.no_source_dependencies",
		require_equals = true,
		value_name = "BOOL",
	)]
	source_dependencies: Option<bool>,

	#[arg(
		default_missing_value = "true",
		id = "checkin.source_dependencies.no_source_dependencies",
		long = "no-source-dependencies",
		num_args = 0..=1,
		overrides_with = "checkin.source_dependencies.source_dependencies",
		require_equals = true,
		value_name = "BOOL",
	)]
	no_source_dependencies: Option<bool>,
}

#[derive(Clone, Debug, Default, clap::Args)]
pub struct Lock {
	/// Whether to write the lock. Use `--lock=auto` to reuse an existing lock kind or prefer a lockattr for files. Use `--lock=file` to write a lockfile, and `--lock=attr` to write a lockattr. `auto` is the default if not specified.
	#[arg(
		default_missing_value = "auto",
		id = "checkin.lock.lock",
		long = "lock",
		num_args = 0..=1,
		overrides_with = "checkin.lock.no_lock",
		require_equals = true,
		value_name = "LOCK",
	)]
	lock: Option<tg::checkin::Lock>,

	/// Disable writing the lock.
	#[arg(
		id = "checkin.lock.no_lock",
		long = "no-lock",
		overrides_with = "checkin.lock.lock"
	)]
	no_lock: bool,
}

#[derive(Clone, Debug, Default, clap::Args)]
pub struct UnsolvedDependencies {
	/// Whether to allow unsolved dependencies.
	#[arg(
		default_missing_value = "true",
		id = "checkin.unsolved_dependencies.unsolved_dependencies",
		long = "unsolved-dependencies",
		num_args = 0..=1,
		overrides_with = "checkin.unsolved_dependencies.no_unsolved_dependencies",
		require_equals = true,
		value_name = "BOOL",
	)]
	unsolved_dependencies: Option<bool>,

	#[arg(
		default_missing_value = "true",
		id = "checkin.unsolved_dependencies.no_unsolved_dependencies",
		long = "no-unsolved-dependencies",
		num_args = 0..=1,
		overrides_with = "checkin.unsolved_dependencies.unsolved_dependencies",
		require_equals = true,
		value_name = "BOOL",
	)]
	no_unsolved_dependencies: Option<bool>,
}

#[derive(Clone, Debug, Default, clap::Args)]
pub struct CheckoutPointers {
	/// Whether to create checkout pointers.
	#[arg(
		default_missing_value = "true",
		id = "checkin.checkout_pointers.checkout_pointers",
		long = "checkout-pointers",
		num_args = 0..=1,
		overrides_with = "checkin.checkout_pointers.no_checkout_pointers",
		require_equals = true,
		value_name = "BOOL",
	)]
	checkout_pointers: Option<bool>,

	#[arg(
		default_missing_value = "true",
		id = "checkin.checkout_pointers.no_checkout_pointers",
		long = "no-checkout-pointers",
		num_args = 0..=1,
		overrides_with = "checkin.checkout_pointers.checkout_pointers",
		require_equals = true,
		value_name = "BOOL",
	)]
	no_checkout_pointers: Option<bool>,
}

#[derive(Clone, Debug, Default, clap::Args)]
pub struct Watch {
	#[arg(
		default_missing_value = "true",
		id = "checkin.watch.no_watch",
		long = "no-watch",
		num_args = 0..=1,
		overrides_with = "checkin.watch.watch",
		require_equals = true,
		value_name = "BOOL",
	)]
	no_watch: Option<bool>,

	/// Whether to watch the source. Defaults to true for non-destructive checkins.
	#[arg(
		default_missing_value = "true",
		id = "checkin.watch.watch",
		long = "watch",
		num_args = 0..=1,
		overrides_with = "checkin.watch.no_watch",
		require_equals = true,
		value_name = "BOOL",
	)]
	watch: Option<bool>,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;

	// Get the updates.
	let updates = args.updates.unwrap_or_default();

	// Canonicalize the path's parent in the caller's filesystem.
	let path = tangram_util::fs::canonicalize_parent(&args.path)
		.await
		.map_err(|error| tg::error!(!error, "failed to canonicalize the path"))?;

	// Check in the artifact.
	let arg = tg::checkin::Arg {
		options: tg::checkin::Options {
			public: args.public,
			..args.options.to_options()
		},
		path,
		updates,
	};
	let stream = client
		.checkin(arg)
		.await
		.map_err(|error| tg::error!(!error, "failed to check in the artifact"))?;
	let output = cli.render_progress_stream(stream).await?;

	// Print.
	Cli::print_referent(&output.artifact, &args.print);

	Ok(())
}

impl TagTimeToLive {
	fn get(&self) -> tg::remote::cache::TimeToLive {
		if self.no_tag_time_to_live {
			tg::remote::cache::TimeToLive::Infinite
		} else {
			self.tag_time_to_live
				.map_or_default(tg::remote::cache::TimeToLive::Duration)
		}
	}
}

impl Solve {
	#[must_use]
	pub fn get(&self) -> bool {
		self.solve.or(self.no_solve.map(|v| !v)).unwrap_or(true)
	}
}

impl Ignore {
	#[must_use]
	pub fn get(&self) -> bool {
		self.ignore.or(self.no_ignore.map(|v| !v)).unwrap_or(true)
	}
}

impl SourceDependencies {
	#[must_use]
	pub fn get(&self) -> bool {
		self.source_dependencies
			.or(self.no_source_dependencies.map(|v| !v))
			.unwrap_or(true)
	}
}

impl Lock {
	#[must_use]
	pub fn get(&self) -> Option<tg::checkin::Lock> {
		if self.no_lock {
			None
		} else {
			self.lock.or(Some(tg::checkin::Lock::default()))
		}
	}
}

impl UnsolvedDependencies {
	#[must_use]
	pub fn get(&self) -> bool {
		self.unsolved_dependencies
			.or(self.no_unsolved_dependencies.map(|v| !v))
			.unwrap_or(false)
	}
}

impl CheckoutPointers {
	#[must_use]
	pub fn get(&self) -> bool {
		self.checkout_pointers
			.or(self.no_checkout_pointers.map(|v| !v))
			.unwrap_or(true)
	}

	#[must_use]
	pub fn get_option(&self) -> Option<bool> {
		self.checkout_pointers
			.or(self.no_checkout_pointers.map(|v| !v))
	}
}

impl Watch {
	#[must_use]
	pub fn get_option(&self) -> Option<bool> {
		self.watch.or(self.no_watch.map(|v| !v))
	}
}

impl Options {
	#[must_use]
	pub fn to_options(&self) -> tg::checkin::Options {
		tg::checkin::Options {
			checkout_pointers: self.checkout_pointers.get(),
			destructive: self.destructive,
			deterministic: self.deterministic,
			ignore: self.ignore.get(),
			lock: self.lock.get(),
			locked: self.locked,
			public: false,
			root: self.root,
			solve: self.solve.get(),
			source_dependencies: self.source_dependencies.get(),
			tag_time_to_live: self.tag_time_to_live.get(),
			unsolved_dependencies: self.unsolved_dependencies.get(),
			watch: self.watch.get_option(),
		}
	}
}
