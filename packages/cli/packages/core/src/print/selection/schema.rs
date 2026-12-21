use super::{Rows, Selection, Source};

const FIELDS: Source = Source {
	aliases: &[],
	payload: None,
	rows: Rows::Plain,
	scalar: false,
};

const DATA: Source = Source {
	payload: Some("data"),
	..FIELDS
};

const DELETED: Source = Source {
	rows: Rows::Nested("deleted"),
	..FIELDS
};
const ENTRIES: Source = Source {
	aliases: &[("id", "/node/node")],
	..FIELDS
};
const PUBLISH: Source = Source {
	aliases: &[("id", "/referent/node")],
	rows: Rows::Flatten,
	..FIELDS
};
const RUNNER_CREATE: Source = Source {
	aliases: &[("token", "/token/token"), ("token_id", "/token/id")],
	payload: Some("data"),
	..FIELDS
};
const SCALAR: Source = Source {
	scalar: true,
	..FIELDS
};
const USAGE: Source = Source {
	aliases: &[("start", "/period/start"), ("end", "/period/end")],
	..FIELDS
};

// Use the same names for argument parsing, help, and rendering.
macro_rules! schema {
	($module:ident, $source:ident, $flag:tt, $help:tt $(, $all:ident: $long:tt, $conflict:tt)?; $($key:ident),+) => {
		pub mod $module {
			use {super::Selection, crate::print::Options, tangram_client::prelude::*, usage_rs::{self as usage, argv::spec::ValueEnum}};

			pub const DEFAULT: Selection = Selection {
				all: false,
				names: None,
				schema: Name::CHOICES,
				source: super::$source,
			};

			#[derive(Clone, Debug, Default, usage::Args)]
			pub struct Args {
				$(
					/// Show all columns.
					#[usage(long = $long, conflicts = $conflict)]
					$all: bool,
				)?

				#[usage(long = $flag, delimiter = ',', value_enum, value_name = "NAMES", help = $help)]
				names: Option<Vec<Name>>,
			}

			#[derive(Clone, Debug)]
			struct Name(&'static str);

			impl Args {
				#[must_use]
				pub fn is_explicit(&self) -> bool {
					self.names.is_some() $(|| self.$all)?
				}

				/// Validate the selection before the command runs, including any names passed by a parent command.
				pub fn apply(&self, options: &mut Options) -> tg::Result<()> {
					let names = self.names.as_ref().map(|names| names.iter().map(|name| name.0).collect());
					let names = names.or_else(|| options.selection.names.take());
					let all = options.selection.all $(|| self.$all)?;
					if options.raw && (all || names.is_some()) {
						return Err(tg::error!("cannot combine --raw with field or column selection"));
					}
					options.selection = DEFAULT.with_names(all, names)?;
					Ok(())
				}
			}

			impl ValueEnum for Name {
				const CHOICES: &'static [&'static str] = &[$(stringify!($key)),+];

				fn from_choice(value: &str) -> Option<Self> {
					Self::CHOICES.iter().copied().find(|name| *name == value).map(Self)
				}
			}
		}
	};
}

macro_rules! columns {
	($module:ident, $source:ident, $($key:ident),+ $(,)?) => {
		schema!($module, $source, "columns", "Show the comma-separated columns in the given order.", all: "all-columns", "--columns"; $($key),+);
	};
}

macro_rules! fields {
	($module:ident, $source:ident, $($key:ident),+ $(,)?) => {
		schema!($module, $source, "fields", "Show the comma-separated fields in the given order."; $($key),+);
	};
}

macro_rules! record_and_list {
	($record:ident, $list:ident, DATA, $($key:ident),+ $(,)?) => {
		fields!($record, DATA, $($key),+);
		columns!($list, DATA, $($key),+, location);
	};
	($record:ident, $list:ident, $source:ident, $($key:ident),+ $(,)?) => {
		fields!($record, $source, $($key),+);
		columns!($list, $source, $($key),+);
	};
}

columns!(
	availability,
	FIELDS,
	available,
	command,
	error,
	log,
	output,
	scope
);
fields!(checkpoint_count, FIELDS, count);
fields!(checkpoint_wait, FIELDS, count, hit, params);
fields!(checkpoint_watch, FIELDS, watch);
columns!(children, FIELDS, id, cached, location, name);
fields!(
	clean,
	FIELDS,
	cached_responses,
	checkout_bytes,
	checkout_files,
	checkouts,
	object_bytes,
	objects,
	processes,
	sandboxes,
	unfinished_cutoff
);
fields!(clock, FIELDS, now);
columns!(deleted, DELETED, id, specifier);
columns!(directories, FIELDS, directory, export);
columns!(entries, ENTRIES, id, parent, specifier, target);
fields!(
	get,
	FIELDS,
	allocation,
	boot,
	cacheable,
	checksum,
	children,
	command,
	cpu,
	created_at,
	creator,
	debug,
	emails,
	error,
	exit,
	expires_at,
	finished_at,
	host,
	hostname,
	id,
	log,
	memory,
	mounts,
	name,
	network,
	output,
	owner,
	parent,
	retry,
	sandbox,
	specifier,
	started_at,
	status,
	stderr,
	stdin,
	stdout,
	stopped_at,
	storage,
	target,
	time_to_live,
	time_to_stop,
	tty,
	usage
);
record_and_list!(
	grant,
	grants,
	DATA,
	id,
	created_at,
	creator,
	permissions,
	resource,
	subject
);
fields!(group, FIELDS, id, name, parent, specifier);
fields!(health, FIELDS, database, diagnostics, processes, version);
columns!(ids, SCALAR, id);
columns!(members, SCALAR, member);
columns!(
	metadata, FIELDS, count, depth, objects, scope, size, solvable, solved
);
columns!(
	object_metadata,
	FIELDS,
	count,
	depth,
	scope,
	size,
	solvable,
	solved
);
fields!(organization, FIELDS, id, name, specifier);
columns!(outdated, FIELDS, compatible, current, latest, referrer);
record_and_list!(
	process,
	processes,
	DATA,
	id,
	cacheable,
	checksum,
	children,
	command,
	created_at,
	creator,
	debug,
	error,
	exit,
	finished_at,
	host,
	log,
	output,
	owner,
	retry,
	sandbox,
	started_at,
	status,
	stderr,
	stdin,
	stdout,
	tty
);
fields!(process_wait, FIELDS, checksum, error, exit, output);
columns!(publish, PUBLISH, id, builds, path, tag);
record_and_list!(remote, remotes, FIELDS, id, name, principal, trusted, url);
record_and_list!(runner, runners, DATA, id, created_at, owner);
fields!(runner_create, RUNNER_CREATE, id, token, token_id);
record_and_list!(
	sandbox,
	sandboxes,
	DATA,
	id,
	allocation,
	boot,
	cpu,
	creator,
	error,
	expires_at,
	hostname,
	memory,
	mounts,
	network,
	owner,
	status,
	stopped_at,
	storage,
	time_to_live,
	time_to_stop,
	usage
);
fields!(sandbox_wait, FIELDS, error);
fields!(server, FIELDS, manager, pid, status);
fields!(
	spawn, FIELDS, cached, command, lease, location, outcome, process
);
columns!(status, SCALAR, status);
fields!(subtree, FIELDS, subtree);
fields!(tag, FIELDS, id, name, parent, specifier, target);
fields!(token, FIELDS, id, created_at, token);
columns!(tokens, DATA, id, created_at, location);
columns!(update, FIELDS, new, old, pattern);
fields!(
	usage,
	USAGE,
	account,
	end,
	object_count,
	object_size,
	process_count,
	sandbox_count,
	sandbox_cpu_consumption,
	sandbox_cpu_reservation,
	sandbox_memory_consumption,
	sandbox_memory_reservation,
	sandbox_storage_consumption,
	sandbox_storage_reservation,
	start
);
fields!(user, FIELDS, id, emails, name, specifier);
fields!(wait, FIELDS, checksum, error, exit, output);
record_and_list!(watch, watches, FIELDS, id, options, path);
