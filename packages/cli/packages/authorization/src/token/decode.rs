use tangram_client::prelude::*;

/// Decode an authorization token without verifying its signature.
#[derive(Clone, Debug, clap::Args)]
#[group(skip)]
pub struct Args {
	#[arg(index = 1)]
	pub token: tg::authorization::Token,
}

#[derive(serde::Serialize)]
struct Output {
	expires_at: i64,

	permissions: Vec<tg::authorization::Permission>,

	#[serde(skip_serializing_if = "Option::is_none")]
	subject: Option<tg::authorization::Subject>,

	resource: tg::Id,

	#[serde(skip_serializing_if = "Option::is_none")]
	root: Option<tg::object::Id>,

	secret_id: u64,

	#[serde(skip_serializing_if = "Option::is_none")]
	sync: Option<tg::sync::Id>,
}

pub fn run(args: Args) -> tg::Result<()> {
	let tg::authorization::Token {
		body:
			tg::authorization::Body {
				expires_at,
				permissions,
				resource,
				root,
				subject,
				sync,
			},
		secret_id,
		..
	} = args.token;
	let output = Output {
		expires_at,
		permissions,
		subject,
		resource,
		root,
		secret_id,
		sync,
	};
	let output = serde_json::to_string(&output)
		.map_err(|error| tg::error!(!error, "failed to serialize the output"))?;
	println!("{output}");

	Ok(())
}
