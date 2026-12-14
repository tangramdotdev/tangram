use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Decode an authorization token without verifying its signature.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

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

pub async fn run(cli: &Cli, args: Args) -> tg::Result<()> {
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

	cli.print_table(&output, args.print, |output| {
		let permissions = output
			.permissions
			.iter()
			.map(ToString::to_string)
			.collect::<Vec<_>>()
			.join(", ");
		Ok(Table::record([
			("Resource", Cell::id(&output.resource)),
			(
				"Subject",
				output.subject.as_ref().map_or_else(Cell::empty, Cell::text),
			),
			("Permissions", Cell::text(permissions)),
			("Expires", Cell::timestamp(output.expires_at)),
			(
				"Root",
				output.root.as_ref().map_or_else(Cell::empty, Cell::id),
			),
			("Secret ID", Cell::number(output.secret_id)),
			(
				"Sync",
				output.sync.as_ref().map_or_else(Cell::empty, Cell::id),
			),
		]))
	})
	.await?;
	Ok(())
}
