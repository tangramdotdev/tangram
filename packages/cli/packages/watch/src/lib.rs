use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

pub mod delete;
pub mod get;
pub mod list;
pub mod touch;

/// Manage watches.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(subcommand)]
	pub command: Command,
}

#[derive(Clone, Debug, usage::Subcommands)]
pub enum Command {
	#[usage(visible_alias = "remove", visible_alias = "rm")]
	Delete(self::delete::Args),

	Get(self::get::Args),

	#[usage(visible_alias = "ls")]
	List(self::list::Args),

	Touch(self::touch::Args),
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	match args.command {
		Command::Delete(args) => {
			crate::delete::run(cli, args).await?;
		},
		Command::Get(args) => {
			crate::get::run(cli, args).await?;
		},
		Command::List(args) => {
			crate::list::run(cli, args).await?;
		},
		Command::Touch(args) => {
			crate::touch::run(cli, args).await?;
		},
	}
	Ok(())
}

pub(crate) async fn resolve_selector(
	selector: tg::watch::Selector,
) -> tg::Result<tg::watch::Selector> {
	match selector {
		tg::watch::Selector::Id(id) => Ok(tg::watch::Selector::Id(id)),
		tg::watch::Selector::Path(path) => {
			let path = tangram_util::fs::canonicalize_parent(&path)
				.await
				.map_err(|error| tg::error!(!error, "failed to canonicalize the path"))?;
			Ok(tg::watch::Selector::Path(path))
		},
	}
}
