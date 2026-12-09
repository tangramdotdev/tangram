use tangram_client::prelude::*;

/// Encode an authorization token signed with an all-zero secret, which no server accepts, for tests of how clients handle tokens.
#[derive(Clone, Debug, clap::Args)]
#[group(skip)]
pub struct Args {
	/// The Unix time in seconds at which the token expires.
	#[arg(long)]
	pub expires_at: i64,

	/// A permission that the token grants.
	#[arg(long = "permission", required = true)]
	pub permissions: Vec<tg::authorization::Permission>,

	/// The principal that scopes the token.
	#[arg(long)]
	pub principal: Option<tg::Principal>,

	/// The resource that the token authorizes.
	#[arg(long)]
	pub resource: tg::Id,

	/// The ID of the secret that the token names.
	#[arg(default_value_t = 0, long)]
	pub secret_id: u64,

	/// The sync that scopes the token.
	#[arg(long)]
	pub sync: Option<tg::sync::Id>,
}

pub fn run(args: Args) -> tg::Result<()> {
	let body = tg::authorization::Body {
		expires_at: args.expires_at,
		permissions: args.permissions,
		principal: args.principal,
		resource: args.resource,
		sync: args.sync,
	};
	let secret = tg::authorization::Secret::new(
		args.secret_id,
		tg::authorization::Algorithm::Blake3,
		[0; 32],
	);
	let token = tg::authorization::Token::sign(body, &secret)?;
	println!("{token}");

	Ok(())
}
