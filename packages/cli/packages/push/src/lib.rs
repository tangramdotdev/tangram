use {tangram_cli_core::Cli, tangram_client::prelude::*};

/// Push nodes.
#[derive(Clone, Debug, clap::Args)]
#[group(skip)]
pub struct Args {
	#[command(flatten)]
	pub ancestors: tangram_cli_core::node::Options,

	#[command(flatten)]
	pub destination: tangram_cli_core::location::Args,

	#[command(flatten)]
	pub eager: Eager,

	/// Replace conflicting named nodes and their descendants.
	#[arg(long, short)]
	pub force: bool,

	#[arg(long)]
	pub group_children: bool,

	#[arg(long)]
	pub metadata: bool,

	#[arg(long)]
	pub organization_children: bool,

	#[command(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[arg(long)]
	pub process_children: bool,

	#[arg(long)]
	pub process_command_objects: bool,

	#[command(flatten)]
	pub process_error_objects: ProcessErrorObjects,

	#[arg(long)]
	pub process_log_objects: bool,

	#[command(flatten)]
	pub process_output_objects: ProcessOutputObjects,

	/// Grant public read access.
	#[arg(long)]
	pub public: bool,

	#[arg(required = true)]
	pub references: Vec<tg::Reference>,

	#[arg(long)]
	pub sandbox_processes: bool,

	#[command(flatten)]
	pub tag_targets: TagTargets,

	#[arg(long)]
	pub user_children: bool,
}

#[derive(Clone, Debug, Default, clap::Args)]
pub struct Eager {
	#[arg(
		default_missing_value = "true",
		id = "push.eager.eager",
		long = "eager",
		num_args = 0..=1,
		overrides_with = "push.eager.lazy",
		require_equals = true,
		value_name = "BOOL",
	)]
	eager: Option<bool>,

	#[arg(
		default_missing_value = "true",
		id = "push.eager.lazy",
		long = "lazy",
		num_args = 0..=1,
		overrides_with = "push.eager.eager",
		require_equals = true,
		value_name = "BOOL",
	)]
	lazy: Option<bool>,
}

#[derive(Clone, Debug, Default, clap::Args)]
pub struct ProcessErrorObjects {
	#[arg(
		default_missing_value = "true",
		id = "push.process_error_objects.no_process_error_objects",
		long = "no-process-error-objects",
		num_args = 0..=1,
		overrides_with = "push.process_error_objects.process_error_objects",
		require_equals = true,
		value_name = "BOOL",
	)]
	no_process_error_objects: Option<bool>,

	#[arg(
		default_missing_value = "true",
		id = "push.process_error_objects.process_error_objects",
		long = "process-error-objects",
		num_args = 0..=1,
		overrides_with = "push.process_error_objects.no_process_error_objects",
		require_equals = true,
		value_name = "BOOL",
	)]
	process_error_objects: Option<bool>,
}

#[derive(Clone, Debug, Default, clap::Args)]
pub struct ProcessOutputObjects {
	#[arg(
		default_missing_value = "true",
		id = "push.process_output_objects.no_process_output_objects",
		long = "no-process-output-objects",
		num_args = 0..=1,
		overrides_with = "push.process_output_objects.process_output_objects",
		require_equals = true,
		value_name = "BOOL",
	)]
	no_process_output_objects: Option<bool>,

	#[arg(
		default_missing_value = "true",
		id = "push.process_output_objects.process_output_objects",
		long = "process-output-objects",
		num_args = 0..=1,
		overrides_with = "push.process_output_objects.no_process_output_objects",
		require_equals = true,
		value_name = "BOOL",
	)]
	process_output_objects: Option<bool>,
}

#[derive(Clone, Debug, Default, clap::Args)]
pub struct TagTargets {
	#[arg(
		default_missing_value = "true",
		id = "push.tag_targets.no_tag_targets",
		long = "no-tag-targets",
		num_args = 0..=1,
		overrides_with = "push.tag_targets.tag_targets",
		require_equals = true,
		value_name = "BOOL",
	)]
	no_tag_targets: Option<bool>,

	#[arg(
		default_missing_value = "true",
		id = "push.tag_targets.tag_targets",
		long = "tag-targets",
		num_args = 0..=1,
		overrides_with = "push.tag_targets.no_tag_targets",
		require_equals = true,
		value_name = "BOOL",
	)]
	tag_targets: Option<bool>,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let destination = args.destination.to_location()?;
	let source = tg::Location::Local(tg::location::Local::default());

	// Get the references.
	let location = Some(source.clone().into());
	let references = args
		.references
		.iter()
		.map(|reference| {
			let mut options = reference.options().clone();
			options.location.clone_from(&location);
			tg::Reference::new(
				reference.node().clone(),
				options,
				reference.export().map(ToOwned::to_owned),
			)
		})
		.collect::<Vec<_>>();
	let mut nodes = Vec::with_capacity(references.len());
	for reference in &references {
		let referent = tangram_cli_reference::get(cli, reference).await?.referent;
		let node = referent.try_map(|node| match node {
			tg::get::Node::Id(id) => Ok(id),
			tg::get::Node::Pointer(_) => Err(tg::error!("expected a node id")),
		})?;
		nodes.push(node);
	}

	// Push the nodes.
	let arg = tg::push::Arg {
		ancestors: args.ancestors.get(),
		destination: destination.clone(),
		eager: args.eager.get(),
		force: args.force,
		group_children: args.group_children,
		nodes,
		metadata: args.metadata,
		organization_children: args.organization_children,
		process_children: args.process_children,
		process_command_objects: args.process_command_objects,
		process_error_objects: args.process_error_objects.get(),
		process_log_objects: args.process_log_objects,
		process_output_objects: args.process_output_objects.get(),
		public: args.public,
		sandbox_processes: args.sandbox_processes,
		source: Some(source),
		tag_targets: args.tag_targets.get(),
		user_children: args.user_children,
	};
	let (header, stream) = client
		.push(arg)
		.await
		.map_err(|error| tg::error!(!error, "failed to push"))?;
	for node in &header.nodes {
		cli.print_info_referent(node, &args.print);
	}
	let output = cli.render_progress_stream(stream).await?;

	print_push_or_pull_amounts(cli, "skipped", &output.skipped);
	print_push_or_pull_amounts(cli, "transferred", &output.transferred);
	for referent in &output.nodes {
		Cli::print_referent(referent, &args.print);
	}

	Ok(())
}

pub fn print_push_or_pull_amounts(cli: &Cli, action: &str, amounts: &tg::push::Amounts) {
	let mut values = [
		(amounts.users, "user", "users"),
		(amounts.organizations, "organization", "organizations"),
		(amounts.groups, "group", "groups"),
		(amounts.secrets, "secret", "secrets"),
		(amounts.tags, "tag", "tags"),
		(amounts.sandboxes, "sandbox", "sandboxes"),
		(amounts.processes, "process", "processes"),
		(amounts.objects, "object", "objects"),
	]
	.into_iter()
	.filter(|(amount, _, _)| *amount > 0)
	.map(|(amount, singular, plural)| {
		let name = if amount == 1 { singular } else { plural };
		format!("{amount} {name}")
	})
	.collect::<Vec<_>>();
	if amounts.bytes > 0 {
		let bytes = byte_unit::Byte::from_u64(amounts.bytes)
			.get_appropriate_unit(byte_unit::UnitType::Decimal);
		values.push(format!("{bytes:#.1}"));
	}
	if values.is_empty() {
		return;
	}
	let message = format!("{action} {}", values.join(", "));
	cli.print_info_message(&message);
}

impl Eager {
	#[must_use]
	pub fn get(&self) -> bool {
		self.eager.or(self.lazy.map(|v| !v)).unwrap_or(false)
	}
}

impl ProcessErrorObjects {
	#[must_use]
	pub fn get(&self) -> bool {
		self.process_error_objects
			.or(self.no_process_error_objects.map(|value| !value))
			.unwrap_or(true)
	}
}

impl ProcessOutputObjects {
	#[must_use]
	pub fn get(&self) -> bool {
		self.process_output_objects
			.or(self.no_process_output_objects.map(|value| !value))
			.unwrap_or(true)
	}
}

impl TagTargets {
	#[must_use]
	pub fn get(&self) -> bool {
		self.tag_targets
			.or(self.no_tag_targets.map(|value| !value))
			.unwrap_or(true)
	}
}
