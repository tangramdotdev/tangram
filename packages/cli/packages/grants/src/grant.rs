use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Grant permissions to a subject on a resource.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Supply an object ancestor for verification. Repeat in order from the root to the resource's parent.
	#[usage(long = "ancestor", value_name = "ID")]
	pub ancestors: Vec<tg::object::Id>,

	/// Create a new grant instead of adding to the creator's existing grant.
	#[usage(long)]
	pub create: bool,

	#[usage(flatten)]
	pub fields: super::get::Fields,

	#[usage(index = 2)]
	pub permissions: Option<tg::Either<tg::authorization::permission::Set, String>>,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(index = 3)]
	pub resource: Option<tg::Selector<tg::Id>>,

	#[usage(index = 1)]
	pub subject: Option<tg::authorization::subject::Selector>,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.fields.apply(&mut args.print)?;

	let subject = args
		.subject
		.ok_or_else(|| tg::error!("expected a subject"))?;
	let permissions = args
		.permissions
		.ok_or_else(|| tg::error!("expected permissions"))?;
	let resource = args
		.resource
		.ok_or_else(|| tg::error!("expected a resource"))?;

	let client = cli.client().await?;
	let arg = tg::grant::grant::Arg {
		create: args.create,
		permissions,
		resource: tg::node::Arg::new(resource.clone(), args.ancestors),
		subject: subject.clone(),
	};
	let output = client
		.grant(arg)
		.await
		.map_err(|error| tg::error!(!error, %resource, %subject, "failed to create the grant"))?;
	if args.print.raw {
		return Cli::print_raw(&output).await;
	}
	cli.print_record(&output.data, args.print).await?;
	Ok(())
}
