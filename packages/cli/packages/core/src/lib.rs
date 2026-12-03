use {std::path::PathBuf, tangram_client::prelude::*, tangram_uri::Uri};

pub use self::config::Config;

pub mod browser;
pub mod client;
pub mod config;
pub mod error;
pub mod location;
pub mod log;
pub mod node;
pub mod print;
pub mod progress;
pub mod server;
pub mod telemetry;
pub mod theme;
pub mod tracing;

pub struct Cli {
	pub args: Args,
	argument_order: Vec<ArgumentKind>,
	pub client: Option<tg::Client>,
	pub config: Option<Config>,
	pub exit: Option<std::process::ExitCode>,
	pub health: Option<tg::Health>,
	pub version: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ArgumentKind {
	String,
	Value,
}

/// The global args.
#[derive(Clone, Debug, clap::Args)]
pub struct Args {
	/// The path to the config file.
	#[arg(env = "TANGRAM_CONFIG", long, short)]
	pub config: Option<PathBuf>,

	/// Override the `directory` key in the config.
	#[arg(env = "TANGRAM_DIRECTORY", long, short)]
	pub directory: Option<PathBuf>,

	#[clap(flatten)]
	pub quiet: Quiet,

	#[command(flatten)]
	pub remotes: RemoteOptions,

	#[clap(flatten)]
	pub start: Start,

	#[arg(env = "TANGRAM_TOKEN", long)]
	pub token: Option<String>,

	/// Override the tracing filter.
	#[arg(env = "TANGRAM_TRACING", long)]
	pub tracing: Option<String>,

	/// Override the HTTP listener URL in the config.
	#[arg(env = "TANGRAM_URL", long, short)]
	pub url: Option<Uri>,
}

#[derive(Clone, Debug, Default, clap::Args)]
pub struct RemoteOptions {
	/// Override the `remotes` key in the config.
	#[arg(
		conflicts_with_all = ["main.remotes.remotes", "main.remotes.trusted_remotes"],
		id = "main.remotes.no_remotes",
		long = "no-remotes"
	)]
	disabled: bool,

	/// Mark remotes as trusted.
	#[arg(
		conflicts_with = "main.remotes.no_remotes",
		id = "main.remotes.trusted_remotes",
		long = "trusted-remotes",
		value_delimiter = ',',
		value_name = "REMOTES"
	)]
	trusted: Option<Vec<String>>,

	/// Override the `remotes` key in the config.
	#[arg(
		conflicts_with = "main.remotes.no_remotes",
		id = "main.remotes.remotes",
		long = "remotes",
		short = 'r',
		value_delimiter = ',',
		value_name = "REMOTES"
	)]
	values: Option<Vec<String>>,
}

#[derive(Clone, Debug, Default, clap::Args)]
pub struct Quiet {
	/// Whether to show progress and other helpful information.
	#[arg(
		default_missing_value = "true",
		id = "main.quiet.quiet",
		long = "quiet",
		num_args = 0..=1,
		overrides_with = "main.quiet.no_quiet",
		require_equals = true,
		short = 'q',
		value_name = "BOOL",
	)]
	quiet: Option<bool>,

	#[arg(
		default_missing_value = "true",
		id = "main.quiet.no_quiet",
		long = "no-quiet",
		num_args = 0..=1,
		overrides_with = "main.quiet.quiet",
		require_equals = true,
		value_name = "BOOL",
	)]
	no_quiet: Option<bool>,
}

#[derive(Clone, Debug, Default, clap::Args)]
pub struct Start {
	/// Whether to start a local server if none is running.
	#[arg(
		default_missing_value = "true",
		id = "main.start.start",
		long = "start",
		num_args = 0..=1,
		overrides_with = "main.start.no_start",
		require_equals = true,
		value_name = "BOOL",
	)]
	start: Option<bool>,

	#[arg(
		default_missing_value = "true",
		id = "main.start.no_start",
		long = "no-start",
		num_args = 0..=1,
		overrides_with = "main.start.start",
		require_equals = true,
		value_name = "BOOL",
	)]
	no_start: Option<bool>,
}

#[must_use]
pub fn before_help(version: &str) -> String {
	let logo = include_str!("tangram.ascii").trim_end();
	format!("Tangram {version}\n\n{logo}")
}

#[must_use]
pub fn version(commit: Option<&str>) -> String {
	let mut version = env!("CARGO_PKG_VERSION").to_owned();
	if let Some(commit) = commit {
		version.push('+');
		version.push_str(commit);
	}
	version
}

impl RemoteOptions {
	pub fn overlay(&mut self, options: &Self) {
		if options.disabled {
			*self = options.clone();
			return;
		}
		if options.trusted.is_some() || options.values.is_some() {
			self.disabled = false;
		}
		if let Some(trusted) = &options.trusted {
			self.trusted = Some(trusted.clone());
		}
		if let Some(values) = &options.values {
			self.values = Some(values.clone());
		}
	}

	#[must_use]
	pub fn values(&self) -> Option<&[String]> {
		if self.disabled {
			Some(&[])
		} else {
			self.values.as_deref()
		}
	}

	#[must_use]
	pub fn trusted(&self) -> Option<&[String]> {
		self.trusted.as_deref()
	}
}

impl Quiet {
	#[must_use]
	pub fn get(&self) -> bool {
		self.quiet
			.or(self.no_quiet.map(|value| !value))
			.or_else(|| {
				std::env::var("TANGRAM_QUIET")
					.ok()
					.and_then(|value| value.parse().ok())
			})
			.unwrap_or(false)
	}
}

impl Start {
	/// Get whether to start a local server from the flags or the `TANGRAM_START` environment variable, returning `None` if neither sets it.
	#[must_use]
	pub fn get(&self) -> Option<bool> {
		self.start
			.or(self.no_start.map(|value| !value))
			.or_else(|| {
				std::env::var("TANGRAM_START")
					.ok()
					.and_then(|value| value.parse().ok())
			})
	}
}

impl Cli {
	#[must_use]
	pub fn new(args: Args, argument_order: Vec<ArgumentKind>, version: String) -> Self {
		Self {
			args,
			argument_order,
			client: None,
			config: None,
			exit: None,
			health: None,
			version,
		}
	}

	pub fn arguments(
		&self,
		strings: Vec<String>,
		values: Vec<String>,
	) -> impl Iterator<Item = (ArgumentKind, String)> + '_ {
		let mut strings = strings.into_iter();
		let mut values = values.into_iter();
		let order = if strings.len() > 0
			&& values.len() > 0
			&& self.argument_order.len() == strings.len() + values.len()
		{
			self.argument_order.as_slice()
		} else {
			&[]
		};
		let mut order = order.iter().copied();
		std::iter::from_fn(move || match order.next() {
			Some(ArgumentKind::String) => strings.next().map(|value| (ArgumentKind::String, value)),
			Some(ArgumentKind::Value) => values.next().map(|value| (ArgumentKind::Value, value)),
			None => strings
				.next()
				.map(|value| (ArgumentKind::String, value))
				.or_else(|| values.next().map(|value| (ArgumentKind::Value, value))),
		})
	}

	fn config_path(&self) -> Option<PathBuf> {
		self.args.config.clone().or_else(Self::default_config_path)
	}

	fn default_config_path() -> Option<PathBuf> {
		let directory = std::env::var_os("XDG_CONFIG_HOME")
			.map(PathBuf::from)
			.filter(|path| path.is_absolute())
			.or_else(|| std::env::home_dir().map(|home| home.join(".config")))?;
		let path = directory.join("tangram/config.json");
		Some(path)
	}

	/// Get the server's directory, which is the `--directory` argument, the `server.directory` key in the config, or the directory of this command.
	pub fn server_directory_path(&self) -> tg::Result<PathBuf> {
		if let Some(directory) = &self.args.directory {
			return Ok(directory.clone());
		}
		let directory = self
			.config
			.as_ref()
			.and_then(|config| config.server.as_ref())
			.and_then(|server| server.directory.as_ref());
		if let Some(directory) = directory {
			if !directory.is_absolute() {
				return Err(tg::error!(
					path = %directory.display(),
					"the config server directory path must be absolute"
				));
			}
			return Ok(directory.clone());
		}
		self.directory_path()
	}

	pub fn directory_path(&self) -> tg::Result<PathBuf> {
		if let Some(directory) = &self.args.directory {
			return Ok(directory.clone());
		}
		let directory = self
			.config
			.as_ref()
			.and_then(|config| config.directory.as_ref());
		if let Some(directory) = directory {
			if !directory.is_absolute() {
				return Err(tg::error!(
					path = %directory.display(),
					"the config directory path must be absolute"
				));
			}
			return Ok(directory.clone());
		}
		let home = std::env::home_dir()
			.ok_or_else(|| tg::error!("failed to get the home directory, pass --directory"))?;
		let path = home.join(".tangram");
		Ok(path)
	}

	/// Initialize miette.
	pub fn initialize_miette() {
		miette::set_hook(Box::new(|_| {
			let theme = miette::GraphicalTheme {
				characters: miette::ThemeCharacters::unicode(),
				styles: miette::ThemeStyles {
					error: owo_colors::style().red(),
					highlights: vec![owo_colors::style().red()],
					link: owo_colors::style().blue(),
					linum: owo_colors::style().dimmed(),
					warning: owo_colors::style().yellow(),
					..miette::ThemeStyles::none()
				},
			};
			let highlighter = miette::highlighters::SyntectHighlighter::new_themed(
				crate::theme::tangram(),
				false,
			);
			let handler = miette::GraphicalReportHandler::new()
				.with_theme(theme)
				.with_syntax_highlighting(highlighter);

			Box::new(handler)
		}))
		.unwrap();
	}

	pub fn set_file_descriptor_limit() -> tg::Result<()> {
		let mut rlimit_nofile = libc::rlimit {
			rlim_cur: 0,
			rlim_max: 0,
		};
		let ret = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut rlimit_nofile) };
		if ret != 0 {
			return Err(tg::error!(
				source = std::io::Error::last_os_error(),
				"failed to get the file descriptor limit"
			));
		}
		rlimit_nofile.rlim_cur = rlimit_nofile.rlim_max;
		let ret = unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &raw const rlimit_nofile) };
		if ret != 0 {
			return Err(tg::error!(
				source = std::io::Error::last_os_error(),
				"failed to set the file descriptor limit"
			));
		}
		Ok(())
	}

	#[cfg(any(feature = "cpython", feature = "quickjs", feature = "v8"))]
	pub async fn spawn_thread<F, T>(f: F) -> tg::Result<T>
	where
		F: FnOnce() -> tg::Result<T> + Send + 'static,
		T: Send + 'static,
	{
		let (sender, receiver) = tokio::sync::oneshot::channel();
		std::thread::spawn(move || {
			let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f))
				.map_err(|payload| {
					let message = payload
						.downcast_ref::<&str>()
						.map(|message| (*message).to_owned())
						.or_else(|| payload.downcast_ref::<String>().cloned());
					tg::error!(?message, "the thread panicked")
				})
				.and_then(|result| result);
			sender.send(result).ok();
		});
		receiver
			.await
			.map_err(|error| tg::error!(!error, "failed to receive the thread result"))?
	}
}
