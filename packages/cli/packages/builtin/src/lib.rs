use {std::path::PathBuf, tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

mod archive;
mod checksum;
mod compress;
mod decompress;
mod download;
mod extract;
mod progress;
mod util;

pub use tangram_cli_builtin_config as config;
#[cfg(any(feature = "quickjs", feature = "v8"))]
pub use tangram_cli_builtin_javascript as javascript;
#[cfg(feature = "cpython")]
pub use tangram_cli_builtin_python as python;

#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(subcommand)]
	pub command: Command,
}

#[derive(Clone, Debug, usage::Subcommands)]
pub enum Command {
	Archive(archive::Args),
	Checksum(checksum::Args),
	Compress(compress::Args),
	Config(config::Args),
	Decompress(decompress::Args),
	Download(download::Args),
	Extract(extract::Args),
	#[cfg(any(feature = "quickjs", feature = "v8"))]
	#[usage(name = "javascript", alias = "js")]
	JavaScript(javascript::Args),
	#[cfg(feature = "cpython")]
	#[usage(alias = "py")]
	Python(python::Args),
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let (named, positional) = match &args.command {
		Command::Archive(args) => (&args.output_named, &args.output_positional),
		Command::Checksum(args) => (&args.output_named, &args.output_positional),
		Command::Compress(args) => (&args.output_named, &args.output_positional),
		Command::Config(_) => (&None, &None),
		Command::Decompress(args) => (&args.output_named, &args.output_positional),
		Command::Download(args) => (&args.output_named, &args.output_positional),
		Command::Extract(args) => (&args.output_named, &args.output_positional),
		#[cfg(any(feature = "quickjs", feature = "v8"))]
		Command::JavaScript(_) => (&None, &None),
		#[cfg(feature = "cpython")]
		Command::Python(_) => (&None, &None),
	};
	let output_path = util::resolve_path(named.clone(), positional.clone());

	let progress_interval = cli.builtin_config().progress_interval;
	let result = match args.command {
		Command::Archive(args) => archive::run(args, progress_interval).await,
		Command::Checksum(args) => checksum::run(args, progress_interval).await,
		Command::Compress(args) => compress::run(args, progress_interval).await,
		Command::Config(args) => config::run(cli, args).await,
		Command::Decompress(args) => decompress::run(args, progress_interval).await,
		Command::Download(args) => download::run(args, progress_interval, &cli.version).await,
		Command::Extract(args) => extract::run(args, progress_interval).await,
		#[cfg(any(feature = "quickjs", feature = "v8"))]
		Command::JavaScript(args) => {
			let outcome = javascript::run(cli, args).await?;
			return report_outcome(cli, outcome);
		},
		#[cfg(feature = "cpython")]
		Command::Python(args) => {
			let outcome = python::run(cli, args).await?;
			return report_outcome(cli, outcome);
		},
	};

	if let Err(error) = &result
		&& let (Some(tangram_output_path), Some(output_path)) = (
			std::env::var_os("TANGRAM_OUTPUT").map(PathBuf::from),
			output_path.as_deref(),
		)
		&& tangram_output_path == output_path
	{
		// Get the error data.
		let Some(data) = error
			.state()
			.object()
			.map(|object| object.unwrap_error_ref().to_data())
		else {
			return result;
		};

		// Create the output if the builtin did not, because the xattr requires it.
		if tokio::fs::symlink_metadata(&tangram_output_path)
			.await
			.is_err()
		{
			tokio::fs::write(&tangram_output_path, b"").await.map_err(
				|error| tg::error!(!error, path = %tangram_output_path.display(), "failed to write the output"),
			)?;
		}

		// Write the error xattr.
		let json = tangram_util::json::to_vec(&data)
			.map_err(|error| tg::error!(!error, "failed to serialize the error"))?;
		tg::file::xattrs::write_error(&tangram_output_path, &json)
			.map_err(|error| tg::error!(!error, "failed to write the error xattr"))?;
	}

	result
}

#[cfg(any(feature = "cpython", feature = "quickjs", feature = "v8"))]
fn report_outcome(cli: &mut Cli, outcome: tg::process::Outcome) -> tg::Result<()> {
	// Report a standalone module's error directly when no parent is collecting the outcome.
	let Some(path) = std::env::var_os("TANGRAM_OUTPUT").map(PathBuf::from) else {
		if let Some(error) = outcome.error {
			return Err(error);
		}
		cli.exit.replace(outcome.exit.into());
		return Ok(());
	};

	// Write the serialized outcome for the parent and mark it with an empty attribute.
	if outcome.output.is_some() || outcome.error.is_some() {
		let bytes = tangram_util::json::to_vec(&outcome.to_data())
			.map_err(|error| tg::error!(!error, "failed to serialize the outcome"))?;
		std::fs::write(&path, bytes).map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to write the outcome"),
		)?;
		tg::file::xattrs::write_outcome(&path, b"")
			.map_err(|error| tg::error!(!error, "failed to write the outcome xattr"))?;
	}
	cli.exit.replace(outcome.exit.into());

	Ok(())
}
