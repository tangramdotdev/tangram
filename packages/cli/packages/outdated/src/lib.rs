use {
	std::{collections::BTreeSet, path::PathBuf},
	tangram_cli_core::{
		Cli,
		print::{Cell, Row, Table},
	},
	tangram_cli_update::{Dependency, dependencies, find_root, normalize_root, try_read_lock},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Get a package's outdated dependencies.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub columns: Columns,

	#[usage(default = ".")]
	pub path: PathBuf,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,
}

tangram_cli_core::columns!(compatible, current, latest, referrer);

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Serialize)]
struct Entry {
	compatible: Option<tg::Specifier>,
	current: tg::Specifier,
	latest: Option<tg::Specifier>,
	referrer: tg::Name,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.columns.apply(&mut args.print)?;

	// Find the root.
	let root = find_root(args.path.clone())
		.await
		.map_err(|error| tg::error!(!error, "failed to find the root"))?;
	let root = normalize_root(root);

	// Deserialize the lock.
	let lock = try_read_lock(root.clone())
		.await
		.map_err(|error| tg::error!(!error, "failed to read lockfile"))?;

	// Collect dependencies.
	let client = cli.client().await?;
	let dependencies = lock
		.as_ref()
		.map_or_default(|lock| dependencies(lock, &root));
	let mut output = BTreeSet::new();
	for (Dependency { pattern, referrer }, current) in dependencies {
		let arg = tg::match_::Arg {
			cached: false,
			cursor: None,
			groups: false,
			limit: Some(1),
			location: None,
			organizations: false,
			pattern: pattern.clone(),
			reverse: true,
			secrets: false,
			tags: true,
			time_to_live: tg::remote::cache::TimeToLive::default(),
			users: false,
		};
		let compatible = client
			.match_(arg)
			.await?
			.items
			.into_iter()
			.find_map(|entry| (entry.kind() == tg::id::Kind::Tag).then_some(entry.specifier));

		let pattern = tg::specifier::Pattern::any_in_parent(pattern.parent.clone());
		let arg = tg::match_::Arg {
			cached: false,
			cursor: None,
			groups: false,
			limit: Some(1),
			location: None,
			organizations: false,
			pattern,
			reverse: true,
			secrets: false,
			tags: true,
			time_to_live: tg::remote::cache::TimeToLive::default(),
			users: false,
		};
		let latest = client
			.match_(arg)
			.await?
			.items
			.into_iter()
			.find_map(|entry| (entry.kind() == tg::id::Kind::Tag).then_some(entry.specifier));

		let entry = Entry {
			compatible,
			current,
			latest,
			referrer,
		};

		if entry.latest.as_ref() == Some(&entry.current) {
			continue;
		}

		output.insert(entry);
	}

	let mut output = output.into_iter().collect::<Vec<_>>();
	output.sort_by_cached_key(|entry| {
		(
			tangram_cli_update::format_referrer(&entry.referrer),
			entry.current.to_string(),
			entry
				.compatible
				.as_ref()
				.map_or_default(ToString::to_string),
			entry.latest.as_ref().map_or_default(ToString::to_string),
		)
	});

	cli.print_table(output.as_slice(), args.print, |items| Ok(render(items)))
		.await?;

	Ok(())
}

fn render(output: &[Entry]) -> Table {
	if output.is_empty() {
		return Table::default();
	}

	let mut table = Table::new(["Current", "Compatible", "Latest", "Referrer"]);
	for entry in output {
		let compatible = match &entry.compatible {
			Some(value) if value != &entry.current => Cell::info(format!("↑ {value}")),
			Some(_) => Cell::warning("latest compatible"),
			None => Cell::error("none"),
		};
		table.push(Row::new([
			Cell::text(&entry.current),
			compatible,
			entry.latest.as_ref().map_or_else(Cell::empty, Cell::text),
			Cell::muted(tangram_cli_update::format_referrer(&entry.referrer)),
		]));
	}

	table
}
