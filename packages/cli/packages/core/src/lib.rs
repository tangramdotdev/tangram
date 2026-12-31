use {std::path::PathBuf, tangram_client::prelude::*, tangram_uri::Uri, usage_rs as usage};

pub use self::{config::Config, depth::Depth};

pub mod browser;
pub mod client;
pub mod config;
pub mod depth;
pub mod error;
pub mod location;
pub mod log;
pub mod node;
pub mod print;
pub mod progress;
pub mod server;
pub mod telemetry;
pub mod terminal;
pub mod theme;
pub mod tracing;

pub struct Cli {
	pub args: Args,
	pub client: Option<tg::Client>,
	pub config: Option<Config>,
	pub exit: Option<std::process::ExitCode>,
	pub health: Option<tg::Health>,
	pub version: String,
}

#[derive(Clone, Debug, usage::ArgGroup)]
#[usage(multiple)]
pub enum Argument {
	/// Set an argument as a string.
	#[usage(
		allow_hyphen_values,
		long = "arg-string",
		short = 'a',
		value_name = "STRING"
	)]
	String(String),

	/// Set an argument as a value.
	#[usage(
		allow_hyphen_values,
		long = "arg-value",
		short = 'A',
		value_name = "VALUE"
	)]
	Value(tg::Value),
}

/// The global args.
#[derive(Clone, derive_more::Debug, usage::Args)]
pub struct Args {
	/// The path to the config file.
	#[usage(long, short)]
	pub config: Option<PathBuf>,

	/// Select the server through the socket in this directory.
	#[usage(long, short)]
	pub directory: Option<PathBuf>,

	#[usage(flatten)]
	pub remotes: RemoteOptions,

	#[usage(flatten)]
	pub start: Start,

	#[usage(long)]
	#[debug(skip)]
	pub token: Option<String>,

	/// Override the tracing filter.
	#[usage(long)]
	pub tracing: Option<String>,

	/// Select a client URL instead of a directory, or override the listener for `serve`.
	#[usage(long, short)]
	pub url: Option<Uri>,

	#[usage(flatten)]
	pub verbosity: Verbosity,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct RemoteOptions {
	/// Override the `remotes` key in the config.
	#[usage(conflicts = ["--remotes", "--trusted-remotes"], long = "no-remotes")]
	disabled: bool,

	/// Mark remotes as trusted.
	#[usage(
		conflicts = "--no-remotes",
		long = "trusted-remotes",
		delimiter = ',',
		value_name = "REMOTES"
	)]
	trusted: Option<Vec<String>>,

	/// Override the `remotes` key in the config.
	#[usage(
		conflicts = "--no-remotes",
		long = "remotes",
		short = 'r',
		delimiter = ',',
		value_name = "REMOTES"
	)]
	values: Option<Vec<String>>,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Start {
	/// Whether to start a local server if none is running.
	#[usage(
		default_missing = "true",
		long = "start",
		overrides = "--no-start",
		require_equals = true,
		value_name = "BOOL"
	)]
	start: Option<bool>,

	#[usage(
		default_missing = "true",
		long = "no-start",
		overrides = "--start",
		require_equals = true,
		value_name = "BOOL"
	)]
	no_start: Option<bool>,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Verbosity {
	/// Suppress informational messages, progress, and the default viewer.
	#[usage(
		default_missing = "true",
		global,
		long = "quiet",
		overrides = "--no-quiet",
		require_equals = true,
		short = 'q',
		value_name = "BOOL"
	)]
	quiet: Option<bool>,

	#[usage(
		default_missing = "true",
		global,
		long = "no-quiet",
		overrides = "--quiet",
		require_equals = true,
		value_name = "BOOL"
	)]
	no_quiet: Option<bool>,

	/// Show resolved references, process IDs, transfer summaries, and published tags.
	#[usage(
		default_missing = "true",
		global,
		long = "verbose",
		overrides = "--no-verbose",
		require_equals = true,
		short = 'v',
		value_name = "BOOL"
	)]
	verbose: Option<bool>,

	#[usage(
		default_missing = "true",
		global,
		long = "no-verbose",
		overrides = "--verbose",
		require_equals = true,
		value_name = "BOOL"
	)]
	no_verbose: Option<bool>,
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

impl Args {
	/// Fill the args that were not given from the environment.
	pub fn apply_env(&mut self) -> tg::Result<()> {
		self.verbosity.apply_env()?;
		self.config = self
			.config
			.take()
			.or_else(|| std::env::var_os("TANGRAM_CONFIG").map(PathBuf::from));
		if self.directory.is_none() && self.url.is_none() {
			if let Ok(url) = std::env::var("TANGRAM_URL") {
				self.url = Some(
					url.parse()
						.map_err(|error| tg::error!(!error, "failed to parse TANGRAM_URL"))?,
				);
			}
			self.token = self
				.token
				.take()
				.or_else(|| std::env::var("TANGRAM_TOKEN").ok());
		}
		self.directory = self
			.directory
			.take()
			.or_else(|| std::env::var_os("TANGRAM_DIRECTORY").map(PathBuf::from));
		self.tracing = self
			.tracing
			.take()
			.or_else(|| std::env::var("TANGRAM_TRACING").ok());
		Ok(())
	}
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

impl Verbosity {
	fn apply_env(&mut self) -> tg::Result<()> {
		let quiet = self.quiet.or(self.no_quiet.map(|value| !value));
		let verbose = self.verbose.or(self.no_verbose.map(|value| !value));
		if verbose == Some(true) && quiet == Some(true) {
			return Err(tg::error!("cannot use --quiet with --verbose"));
		}
		let env = |name: &str| {
			std::env::var(name)
				.ok()
				.and_then(|value| value.parse::<bool>().ok())
				.unwrap_or(false)
		};
		let quiet = quiet.unwrap_or_else(|| verbose != Some(true) && env("TANGRAM_QUIET"));
		self.quiet = Some(quiet);
		self.verbose = Some(!quiet && verbose.unwrap_or_else(|| env("TANGRAM_VERBOSE")));
		Ok(())
	}

	#[must_use]
	pub fn quiet(&self) -> bool {
		self.quiet.unwrap_or(false)
	}

	#[must_use]
	pub fn verbose(&self) -> bool {
		self.verbose.unwrap_or(false)
	}
}

impl Cli {
	#[must_use]
	pub fn new(args: Args, version: String) -> Self {
		Self {
			args,
			client: None,
			config: None,
			exit: None,
			health: None,
			version,
		}
	}

	#[must_use]
	pub fn config_path(&self) -> Option<PathBuf> {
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
	pub fn spawn_thread<F, T>(f: F) -> impl Future<Output = tg::Result<T>>
	where
		F: FnOnce() -> tg::Result<T> + Send + 'static,
		T: Send + 'static,
	{
		// Start the thread immediately so callers can send it work before awaiting its result.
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

		async move {
			receiver
				.await
				.map_err(|error| tg::error!(!error, "failed to receive the thread result"))?
		}
	}
}

impl From<Argument> for tg::Value {
	fn from(argument: Argument) -> Self {
		match argument {
			Argument::String(string) => Self::String(string),
			Argument::Value(value) => value,
		}
	}
}
