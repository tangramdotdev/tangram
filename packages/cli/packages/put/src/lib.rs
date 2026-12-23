use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Put an object or a process.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Put the object's raw bytes.
	#[usage(long)]
	pub bytes: bool,

	/// Set the expected object ID.
	#[usage(long)]
	pub id: Option<tg::object::Id>,

	pub input: Option<String>,

	/// Set the object kind or use process to read process data as JSON.
	#[usage(long, short)]
	pub kind: Option<tg::id::Kind>,

	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::ReferentOptions,

	/// Grant public read access.
	#[usage(long)]
	pub public: bool,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	if args.kind == Some(tg::id::Kind::Process) {
		if args.id.is_some() || args.bytes {
			return Err(tg::error!(
				"--kind process cannot be used with --id or --bytes"
			));
		}
		let args = tangram_cli_process::put::Args {
			data: args.input,
			location: args.location,
			public: args.public,
			raw: args.print.raw,
		};
		tangram_cli_process::put::run(cli, args).await?;
	} else {
		let kind = args.kind.map(tg::object::Kind::try_from).transpose()?;
		let args = tangram_cli_object::put::Args {
			bytes: args.bytes,
			id: args.id,
			input: args.input,
			kind,
			location: args.location,
			print: args.print,
			public: args.public,
		};
		tangram_cli_object::put::run(cli, args).await?;
	}

	Ok(())
}
