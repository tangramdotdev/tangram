use {std::path::PathBuf, tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Check out nodes.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Whether to check out the artifact's dependencies.
	#[usage(flatten)]
	pub dependencies: Dependencies,

	/// Whether to overwrite an existing filesystem object at the path.
	#[usage(long, requires = "--path", short)]
	pub force: bool,

	/// Whether to write a lock.
	#[usage(flatten)]
	pub lock: Lock,

	/// The path to check out the artifact to.
	#[usage(long)]
	pub path: Option<PathBuf>,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	/// The nodes to check out.
	#[usage(required)]
	pub references: Vec<tg::Reference>,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Dependencies {
	/// Whether to check out the artifact's dependencies.
	#[usage(
		default_missing = "true",
		long = "dependencies",
		overrides = "--no-dependencies",
		require_equals = true,
		value_name = "BOOL"
	)]
	dependencies: Option<bool>,

	#[usage(
		default_missing = "true",
		long = "no-dependencies",
		overrides = "--dependencies",
		require_equals = true,
		value_name = "BOOL"
	)]
	no_dependencies: Option<bool>,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Lock {
	/// Whether to write the lock. Use `--lock=auto` to reuse an existing lock kind or prefer a lockattr for files. Use `--lock=file` to write a lockfile, and `--lock=attr` to write a lockattr. `auto` is the default if not specified.
	#[usage(
		default_missing = "auto",
		long = "lock",
		overrides = "--no-lock",
		require_equals = true,
		value_name = "LOCK"
	)]
	lock: Option<tg::checkout::Lock>,

	/// Disable writing the lock.
	#[usage(long = "no-lock", overrides = "--lock")]
	no_lock: bool,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	args.print.validate_string()?;

	let client = cli.client().await?;

	// Get the absolute path.
	let path = if let Some(path) = args.path {
		let path = tangram_util::fs::canonicalize_parent(path)
			.await
			.map_err(|error| tg::error!(!error, "failed to canonicalize the path"))?;
		Some(path)
	} else {
		None
	};
	if path.is_none() && args.dependencies.is_set() {
		return Err(tg::error!(
			"the dependencies option cannot be set for an internal checkout"
		));
	}
	if path.is_none() && args.lock.is_set() {
		return Err(tg::error!(
			"the lock option cannot be set for an internal checkout"
		));
	}

	// Get the nodes.
	let referents = tangram_cli_reference::resolve_references(cli, &args.references).await?;
	let mut nodes = Vec::with_capacity(referents.len());
	for referent in referents {
		let node = referent.try_map(|node| match node {
			tg::resolve::Edge::Id(id)
				if tg::artifact::Id::try_from(id.clone()).is_ok()
					|| matches!(
						id.kind(),
						tg::id::Kind::Group
							| tg::id::Kind::Organization
							| tg::id::Kind::Tag
							| tg::id::Kind::User
					) =>
			{
				Ok(id)
			},
			tg::resolve::Edge::Id(id) if id.kind().is_object() => {
				Err(tg::error!("expected an artifact"))
			},
			tg::resolve::Edge::Id(id) => {
				Err(tg::error!(kind = %id.kind(), "expected an object ID"))
			},
			tg::resolve::Edge::Pointer(_) => Err(tg::error!("cannot check out a graph pointer")),
		})?;
		nodes.push(node);
	}
	let external_artifact = path.as_ref().and_then(|_| {
		nodes
			.first()
			.filter(|_| nodes.len() == 1)
			.and_then(|node| tg::artifact::Id::try_from(node.node.clone()).ok())
	});

	// Check out the artifact.
	let dependencies = args.dependencies.get();
	let force = args.force;
	let lock = path.as_ref().and_then(|_| args.lock.get());
	let arg = tg::checkout::Arg {
		dependencies,
		extension: None,
		force,
		lock,
		nodes,
		path,
	};
	let stream = client.checkout(arg).await.map_err(|error| {
		if let Some(artifact) = &external_artifact {
			tg::error!(!error, %artifact, "failed to create the checkout stream")
		} else {
			tg::error!(!error, "failed to create the checkout stream")
		}
	})?;
	let output = cli.render_progress_stream(stream).await.map_err(|error| {
		if let Some(artifact) = &external_artifact {
			tg::error!(!error, %artifact, "failed to check out the artifact")
		} else {
			error
		}
	})?;

	// Print the outputs.
	if args.print.raw {
		return Cli::print_raw(&output).await;
	}
	Cli::print_strings(output.paths.iter().map(|path| path.display()), &args.print)?;

	Ok(())
}

impl Dependencies {
	#[must_use]
	pub fn get(&self) -> bool {
		self.dependencies
			.or(self.no_dependencies.map(|v| !v))
			.unwrap_or(true)
	}

	#[must_use]
	pub fn is_set(&self) -> bool {
		self.dependencies.is_some() || self.no_dependencies.is_some()
	}
}

impl Lock {
	#[must_use]
	pub fn get(&self) -> Option<tg::checkout::Lock> {
		if self.no_lock {
			None
		} else {
			self.lock.or(Some(tg::checkout::Lock::default()))
		}
	}

	#[must_use]
	pub fn is_set(&self) -> bool {
		self.lock.is_some() || self.no_lock
	}
}
