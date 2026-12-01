use {
	futures::{TryStreamExt as _, stream::FuturesUnordered},
	std::path::PathBuf,
	tangram_cli_core::Cli,
	tangram_client::prelude::*,
};

/// Touch a watch.
#[derive(Clone, Debug, clap::Args)]
#[group(skip)]
pub struct Args {
	/// The file system event kind.
	#[arg(default_value = "any", long, value_enum)]
	kind: Kind,

	/// The paths to touch.
	#[arg(index = 2)]
	paths: Vec<PathBuf>,

	/// The watch's ID or path.
	#[arg(index = 1)]
	watch: tg::watch::Selector,
}

#[derive(Clone, Copy, Debug, clap::ValueEnum)]
enum Kind {
	Any,
	Remove,
	Rename,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let watch = crate::resolve_selector(args.watch).await?;
	let paths = args
		.paths
		.into_iter()
		.map(tangram_util::fs::canonicalize_parent)
		.collect::<FuturesUnordered<_>>()
		.try_collect()
		.await
		.map_err(|error| tg::error!(!error, "failed to canonicalize the paths"))?;
	let kind = match args.kind {
		Kind::Any => tg::watch::touch::Kind::Any,
		Kind::Remove => tg::watch::touch::Kind::Remove,
		Kind::Rename => tg::watch::touch::Kind::Rename,
	};
	let arg = tg::watch::touch::Arg { kind, paths };
	client
		.touch_watch(&watch, arg)
		.await
		.map_err(|error| tg::error!(!error, %watch, "failed to touch the watch"))?;

	Ok(())
}
