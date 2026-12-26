use {
	std::io::{IsTerminal as _, Read as _},
	tangram_cli_core::Cli,
	tangram_client::prelude::*,
	tangram_futures::task::Task,
	usage_rs as usage,
};

/// View a node.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub alternate_screen: AlternateScreen,

	/// Collapse process children when processes finish.
	#[usage(long)]
	pub collapse_process_children: bool,

	/// The maximum depth to render, in levels below the root. Zero renders only the root.
	#[usage(long)]
	pub depth: Option<u32>,

	/// Expand groups.
	#[usage(long)]
	pub expand_groups: bool,

	/// Expand metadata.
	#[usage(long)]
	pub expand_metadata: bool,

	/// Expand objects.
	#[usage(long)]
	pub expand_objects: bool,

	/// Expand organizations.
	#[usage(long)]
	pub expand_organizations: bool,

	/// Expand processes.
	#[usage(long)]
	pub expand_processes: bool,

	/// Expand sandboxes.
	#[usage(long)]
	pub expand_sandboxes: bool,

	/// Expand tags.
	#[usage(long)]
	pub expand_tags: bool,

	/// Expand users.
	#[usage(long)]
	pub expand_users: bool,

	/// Choose the mode, either inline or fullscreen.
	#[usage(default = "fullscreen", long, value_enum)]
	pub mode: Mode,

	/// The reference to view.
	#[usage(default = ".")]
	pub reference: tg::Reference,

	/// Choose processes or graph for a process root.
	#[usage(default = "processes", long, value_enum)]
	pub tree: Tree,
}

#[derive(Clone, Copy, Debug, Default, deser::Deserialize, deser::Serialize, usage::ValueEnum)]
#[deser(rename_all = "snake_case")]
pub enum Mode {
	#[default]
	Fullscreen,

	Inline,
}

#[derive(Clone, Copy, Debug, usage::ValueEnum)]
pub enum Tree {
	Graph,
	Processes,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct AlternateScreen {
	#[usage(
		default_missing = "true",
		hide,
		long = "alternate-screen",
		overrides = "--no-alternate-screen",
		require_equals = true,
		value_name = "BOOL"
	)]
	alternate_screen: Option<bool>,

	#[usage(
		default_missing = "true",
		hide,
		long = "no-alternate-screen",
		overrides = "--alternate-screen",
		require_equals = true,
		value_name = "BOOL"
	)]
	no_alternate_screen: Option<bool>,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	// Get the node.
	let output = tangram_cli_reference::resolve(cli, &args.reference).await?;
	let client = cli.client().await?;
	let root = get_node(&client, output).await?;

	// Create a channel to send the exit signal when stdin finishes reading.
	let (exit_sender, exit_receiver) = tokio::sync::oneshot::channel();
	let _stdin = if std::io::stdin().is_terminal() {
		None
	} else {
		Some(Task::spawn_blocking(move |_| {
			let mut buf = vec![0u8; 1024];
			loop {
				match std::io::stdin().read(&mut buf) {
					Ok(0) | Err(_) => break,
					Ok(_) => {},
				}
			}
			exit_sender.send(()).ok();
		}))
	};

	let alternate_screen = args.alternate_screen.get().unwrap_or(true);
	let config = cli.viewer_config();
	let config_path = cli.config_path();
	let outcome = Task::spawn_blocking(move |stop| -> tg::Result<tangram_cli_viewer::Outcome> {
		let local_set = tokio::task::LocalSet::new();
		let runtime = tokio::runtime::Builder::new_current_thread()
			.enable_all()
			.build()
			.map_err(|error| tg::error!(!error, "failed to create the tokio runtime"))?;
		let outcome = local_set.block_on(&runtime, async move {
			let inline = matches!(args.mode, Mode::Inline);
			let options = tangram_cli_viewer::Options {
				collapse_process_children: args.collapse_process_children,
				config,
				depth: args.depth,
				expand_groups: args.expand_groups,
				expand_metadata: args.expand_metadata,
				expand_objects: args.expand_objects,
				expand_organizations: args.expand_organizations,
				expand_processes: args.expand_processes,
				expand_sandboxes: args.expand_sandboxes,
				expand_tags: args.expand_tags,
				expand_users: args.expand_users,
				expand_values: inline,
				graph: matches!(args.tree, Tree::Graph),
				inline,
			};
			let mut viewer =
				tangram_cli_viewer::Viewer::new(&client, root, exit_receiver, options)?;
			let outcome = if inline {
				viewer.run_inline(stop, true).await?
			} else {
				viewer
					.run_fullscreen(stop, alternate_screen, config_path.as_deref())
					.await?
			};

			Ok::<_, tg::Error>(outcome)
		})?;

		Ok(outcome)
	})
	.wait()
	.await
	.map_err(|error| tg::error!(!error, "the viewer task panicked"))??;
	match outcome {
		tangram_cli_viewer::Outcome::Finished | tangram_cli_viewer::Outcome::Quit => {},
		tangram_cli_viewer::Outcome::Interrupt => {
			cli.exit.replace(130.into());
		},
		tangram_cli_viewer::Outcome::Terminate => {
			cli.exit.replace(143.into());
		},
	}

	Ok(())
}

impl AlternateScreen {
	#[must_use]
	pub fn new(flag: bool) -> Self {
		Self {
			alternate_screen: Some(flag),
			no_alternate_screen: None,
		}
	}

	#[must_use]
	pub fn get(&self) -> Option<bool> {
		self.alternate_screen
			.or(self.no_alternate_screen.map(|v| !v))
	}
}

async fn get_node(
	client: &tg::Client,
	output: tg::resolve::Output,
) -> tg::Result<tg::Named<tangram_cli_viewer::Item>> {
	let tg::resolve::Output { referent } = output;
	let tg::Referent { node, options } = referent;
	let location = options.location.clone().map(Into::into);
	let node = match node {
		tg::referent::Node::Id(id) if id.kind().is_object() => {
			let object = id.try_into()?;
			let object = tg::Object::with_id_and_ancestors(object, &options.ancestors);
			tangram_cli_viewer::Item::Value(object.into())
		},
		tg::referent::Node::Id(id) => match id.kind() {
			tg::id::Kind::Group => {
				let id = id.try_into()?;
				let arg = tg::group::get::Arg {
					location: location.clone(),
					..tg::group::get::Arg::default()
				};
				let group = client
					.try_get_group(&tg::group::Selector::Id(id), arg)
					.await?
					.ok_or_else(|| tg::error!("failed to find the group"))?;
				tangram_cli_viewer::Item::Group(group)
			},
			tg::id::Kind::Organization => {
				let id = id.try_into()?;
				let arg = tg::organization::get::Arg {
					location: location.clone(),
					..tg::organization::get::Arg::default()
				};
				let organization = client
					.try_get_organization(&tg::organization::Selector::Id(id), arg)
					.await?
					.ok_or_else(|| tg::error!("failed to find the organization"))?;
				tangram_cli_viewer::Item::Organization(organization)
			},
			tg::id::Kind::Process => {
				let id = id.try_into()?;
				let referent = tg::Referent::new(id, options.clone());
				let process = tg::Process::with_referent(referent);
				process
					.try_load_with_instance(client)
					.await?
					.ok_or_else(|| {
						tg::error!("failed to find the process, or to prove permission to it")
					})?;
				tangram_cli_viewer::Item::Process(process)
			},
			tg::id::Kind::Sandbox => {
				let id = id.try_into()?;
				let referent = tg::Referent::new(id, options.clone());
				let sandbox = tg::Sandbox::with_referent(referent);
				sandbox
					.try_load_with_instance(client)
					.await?
					.ok_or_else(|| {
						tg::error!("failed to find the sandbox, or to prove permission to it")
					})?;
				tangram_cli_viewer::Item::Sandbox(sandbox)
			},
			tg::id::Kind::Tag => {
				let id = id.try_into()?;
				let arg = tg::tag::get::Arg {
					location: location.clone(),
					..tg::tag::get::Arg::default()
				};
				let tag = client
					.try_get_tag(&tg::tag::Selector::Id(id), arg)
					.await?
					.ok_or_else(|| tg::error!("failed to find the tag"))?
					.into();
				tangram_cli_viewer::Item::Tag(tag)
			},
			tg::id::Kind::User => {
				let id = id.try_into()?;
				let arg = tg::user::get::Arg {
					location,
					..tg::user::get::Arg::default()
				};
				let user = client
					.try_get_user(&tg::user::Selector::Id(id), arg)
					.await?
					.ok_or_else(|| tg::error!("failed to find the user"))?;
				tangram_cli_viewer::Item::User(user)
			},
			tg::id::Kind::Blob
			| tg::id::Kind::Command
			| tg::id::Kind::Directory
			| tg::id::Kind::Error
			| tg::id::Kind::File
			| tg::id::Kind::Graph
			| tg::id::Kind::Symlink => unreachable!(),
			tg::id::Kind::Runner | tg::id::Kind::Scheduler => {
				return Err(tg::error!(%id, "cannot view the node"));
			},
			_ => {
				return Err(tg::error!(%id, "cannot view the node"));
			},
		},
		tg::referent::Node::Pointer(pointer) => {
			let graph = pointer.graph.clone();
			let graph = tg::Graph::with_id_and_ancestors(graph, &options.ancestors);
			tangram_cli_viewer::Item::Value(tg::Object::from(graph).into())
		},
	};
	let item = tg::Named::new(node, options.into());

	Ok(item)
}
