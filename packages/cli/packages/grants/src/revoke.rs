use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Revoke permissions from the grant to a subject on a resource.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Supply an object ancestor for verification. Repeat in order from the root to the resource's parent.
	#[usage(long = "ancestor", value_name = "ID")]
	pub ancestors: Vec<tg::object::Id>,

	#[usage(index = 2)]
	pub permissions: tg::Either<tg::authorization::permission::Set, String>,

	#[usage(index = 3)]
	pub resource: tg::Selector<tg::Id>,

	#[usage(index = 1)]
	pub subject: tg::authorization::subject::Selector,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let arg = tg::grant::revoke::Arg {
		permissions: args.permissions.clone(),
		resource: tg::node::Arg::new(args.resource.clone(), args.ancestors),
		subject: args.subject.clone(),
	};
	client.revoke(arg).await.map_err(
		|error| tg::error!(!error, resource = %args.resource, subject = %args.subject, "failed to revoke the grant"),
	)?;

	Ok(())
}
