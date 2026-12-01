use {std::path::PathBuf, tangram_client::prelude::*};

/// Serve sandbox requests.
#[derive(Clone, Debug, clap::Args)]
#[group(skip)]
pub struct Args {
	#[command(flatten)]
	pub http2: super::Http2,

	#[arg(action = clap::ArgAction::Append, long = "library-path", num_args = 1)]
	pub library_paths: Vec<PathBuf>,

	#[command(flatten)]
	pub listen: Listen,

	#[arg(long, hide = true)]
	pub namespaces: Option<PathBuf>,

	#[arg(long)]
	pub output_path: PathBuf,

	#[arg(long)]
	pub url: tangram_uri::Uri,

	#[arg(long)]
	pub tangram_path: PathBuf,
}

#[derive(Clone, Debug, Default, clap::Args)]
pub struct Listen {
	#[arg(
		default_missing_value = "true",
		id = "serve.listen.connect",
		long = "connect",
		num_args = 0..=1,
		overrides_with = "serve.listen.listen",
		require_equals = true,
		value_name = "BOOL",
	)]
	connect: Option<bool>,

	#[arg(
		default_missing_value = "true",
		id = "serve.listen.listen",
		long = "listen",
		num_args = 0..=1,
		overrides_with = "serve.listen.connect",
		require_equals = true,
		value_name = "BOOL",
	)]
	listen: Option<bool>,
}

pub async fn run(args: Args) -> tg::Result<()> {
	let arg = tangram_sandbox::serve::Arg {
		http2: args.http2.config(),
		library_paths: args.library_paths,
		listen: args.listen.get(),
		namespaces: args.namespaces,
		output_path: args.output_path,
		tangram_path: args.tangram_path,
		url: args.url,
	};
	tangram_sandbox::serve::run(&arg).await?;
	Ok(())
}

impl Listen {
	#[must_use]
	pub fn get(&self) -> bool {
		self.listen
			.or(self.connect.map(|value| !value))
			.unwrap_or(true)
	}
}
