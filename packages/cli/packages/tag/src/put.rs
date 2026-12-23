use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Put a tag.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub ancestors: tangram_cli_core::node::Ancestors,

	#[usage(flatten)]
	pub checkin: tangram_cli_checkin::Options,

	/// Replace a conflicting named node and its descendants.
	#[usage(long, short)]
	pub force: bool,

	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(long = "public")]
	pub public: bool,

	#[usage(default = ".", index = 2)]
	pub reference: tg::Reference,

	#[usage(index = 1)]
	pub specifier: Option<tg::Specifier>,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;

	// Get the reference.
	let mut reference = args.reference.clone();
	let mut options = reference.options().clone();
	options.follow = true;
	reference.set_options(options);
	let arg = tg::resolve::Arg {
		checkin: args.checkin.to_options(),
		..Default::default()
	};
	let referent = tangram_cli_reference::resolve_with_arg(cli, &reference, arg)
		.await?
		.referent;
	let target = match referent.node {
		tg::referent::Node::Id(id) if id.kind() == tg::id::Kind::Process => id
			.try_into()
			.map(|id: tg::process::Id| tg::tag::data::Target::from(id))?,
		tg::referent::Node::Id(id) => id
			.try_into()
			.map(|id: tg::object::Id| tg::tag::data::Target::from(id))?,
		tg::referent::Node::Pointer(_) => return Err(tg::error!("expected an ID")),
	};

	// Put the tag.
	let target = tg::node::Arg::new(target, referent.options.ancestors);
	let arg = tg::tag::put::Arg {
		ancestors: args.ancestors.get(),
		force: args.force,
		location: args.location.get(),
		public: args.public,
		specifier: args
			.specifier
			.clone()
			.ok_or_else(|| tg::error!("expected a specifier"))?,
		target,
	};
	client
		.put_tag(arg)
		.await
		.map_err(|error| tg::error!(!error, "failed to put the tag"))?;

	Ok(())
}
