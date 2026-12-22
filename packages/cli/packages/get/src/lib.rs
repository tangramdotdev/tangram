use {
	futures::{FutureExt as _, TryStreamExt as _},
	tangram_cli_core::{Cli, print},
	tangram_client::prelude::*,
	usage_rs as usage,
};

pub mod resolve;

/// Resolve a reference and get its target.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Get the availability.
	#[usage(long, requires = "--raw")]
	pub availability: bool,

	/// Include blob contents in TGON.
	#[usage(long, conflicts = ["--json", "--raw", "--table", "--fields"])]
	pub blobs: bool,

	/// Write the serialized bytes of an object to stdout.
	#[usage(long, conflicts = ["--blobs", "--compact", "--depth", "--json", "--pretty", "--print", "--raw", "--table"])]
	pub bytes: bool,

	/// Only use cached remote results. Do not fetch from remotes.
	#[usage(long)]
	pub cached: bool,

	/// Set the depth of objects to load for TGON.
	#[usage(long, conflicts = ["--json", "--raw", "--table", "--fields"])]
	pub depth: Option<print::Depth>,

	#[usage(flatten)]
	pub fields: Fields,

	#[usage(flatten)]
	pub locations: tangram_cli_core::location::Args,

	/// Get the metadata.
	#[usage(long, requires = "--raw")]
	pub metadata: bool,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::NodeOptions,

	pub reference: tg::Reference,

	#[usage(flatten)]
	pub time_to_live: tangram_cli_reference::TimeToLive,
}

tangram_cli_core::fields!(
	allocation,
	boot,
	cacheable,
	checksum,
	children,
	command,
	cpu,
	created_at,
	creator,
	debug,
	emails,
	error,
	exit,
	expires_at,
	finished_at,
	host,
	hostname,
	id,
	log,
	memory,
	mounts,
	name,
	network,
	options,
	output,
	owner,
	parent,
	path,
	permissions,
	principal,
	resource,
	retry,
	sandbox,
	specifier,
	started_at,
	status,
	stderr,
	stdin,
	stdout,
	stopped_at,
	storage,
	subject,
	target,
	time_to_live,
	time_to_stop,
	trusted,
	tty,
	url,
	usage
);

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	// Validate the selection before resolving the reference.
	let mut print = match args.print.format {
		Some(print::NodeFormat::Tgon) => print::Options::default(),
		_ => args.print.table_options()?,
	};
	args.fields.apply(&mut print)?;

	args.locations.set_from_reference_if_unset(&args.reference);
	let reference = args.locations.apply_to_reference(&args.reference);
	let (reference, relative) = tangram_cli_reference::prepare(&reference).await?;
	let resolve = tg::resolve::Arg {
		cached: args.cached,
		time_to_live: args.time_to_live.get(),
		..Default::default()
	};
	let arg = tg::get::Arg {
		availability: args.availability,
		metadata: args.metadata,
		resolve,
	};
	let client = cli.client().await?;
	let stream = client
		.try_get(&reference, arg)
		.await
		.map_err(|error| tg::error!(!error, %reference, "failed to get the reference"))?;

	// Keep the resolved ID and location for decoding objects.
	let mut resolved = None;
	let stream = stream.and_then(|mut event| {
		let result = if let tg::progress::Event::Resolved(referent) = &mut event {
			resolved = Some(referent.clone());
			if relative {
				tangram_cli_reference::relativize(referent)
			} else {
				Ok(())
			}
		} else {
			Ok(())
		};
		std::future::ready(result.map(|()| event))
	});
	let output = cli
		.render_progress_stream(stream)
		.boxed()
		.await
		.map_err(|error| tg::error!(!error, %reference, "failed to get the reference"))?
		.ok_or_else(|| tg::error!(%reference, "failed to get the reference"))?;
	if args.print.raw {
		return Cli::print_raw(&output).await;
	}
	if !matches!(output, tg::get::Output::Object(_))
		&& (args.bytes
			|| args.blobs
			|| args.depth.is_some()
			|| args.print.format == Some(print::NodeFormat::Tgon))
	{
		return Err(tg::error!(
			"--bytes, --blobs, --depth and --print=tgon require an object"
		));
	}

	match output {
		tg::get::Output::Grant(output) => {
			tangram_cli_grants::get::Fields::default().apply(&mut print)?;
			cli.print_record(&output.data, print).await?;
		},
		tg::get::Output::Group(output) => {
			tangram_cli_group::get::Fields::default().apply(&mut print)?;
			cli.print_record(&output.data, print).await?;
		},
		tg::get::Output::Organization(output) => {
			tangram_cli_organization::get::Fields::default().apply(&mut print)?;
			cli.print_record(&output.data, print).await?;
		},
		tg::get::Output::Process(output) => {
			tangram_cli_process::get::Fields::default().apply(&mut print)?;
			cli.print_record(&output.data, print).await?;
		},
		tg::get::Output::Remote(output) => {
			tangram_cli_remote::get::Fields::default().apply(&mut print)?;
			cli.print_record(&output.data, print).await?;
		},
		tg::get::Output::Runner(output) => {
			tangram_cli_runner::get::Fields::default().apply(&mut print)?;
			cli.print_record(&output.data, print).await?;
		},
		tg::get::Output::Sandbox(output) => {
			tangram_cli_sandbox::get::Fields::default().apply(&mut print)?;
			cli.print_record(&output.data, print).await?;
		},
		tg::get::Output::Secret(output) => {
			tangram_cli_secret::get::Fields::default().apply(&mut print)?;
			cli.print_record(&output.data, print).await?;
		},
		tg::get::Output::Tag(output) => {
			tangram_cli_tag::get::Fields::default().apply(&mut print)?;
			cli.print_record(&output.data, print).await?;
		},
		tg::get::Output::Token(output) => {
			tangram_cli_token::get::Fields::default().apply(&mut print)?;
			cli.print_record(&output.data, print).await?;
		},
		tg::get::Output::User(output) => {
			tangram_cli_user::get::Fields::default().apply(&mut print)?;
			cli.print_record(&output.data, print).await?;
		},
		tg::get::Output::Watch(output) => {
			tangram_cli_watch::get::Fields::default().apply(&mut print)?;
			cli.print_record(&output.data, print).await?;
		},
		tg::get::Output::Object(output) => {
			if print.selection.is_explicit() {
				return Err(tg::error!("the reference does not have selectable fields"));
			}
			if print.format().is_some() {
				return Err(tg::error!(
					"expected --print=tgon, --bytes or --raw for an object"
				));
			}
			let print = print::ValueOptions {
				blobs: args.blobs,
				depth: args.depth,
				style: args.print.style,
				..Default::default()
			};
			let referent = resolved.ok_or_else(|| tg::error!("missing the resolved object"))?;
			let location = args.locations.get_for_options(&referent);
			let tg::resolve::Edge::Id(id) = referent.node else {
				return Err(tg::error!("expected an object ID"));
			};
			tangram_cli_object::get::print_output(
				cli,
				id.try_into()?,
				output,
				location,
				args.bytes,
				print,
			)
			.await?;
		},
		tg::get::Output::Pointer(pointer) => {
			if print.selection.is_explicit() {
				return Err(tg::error!("the reference does not have selectable fields"));
			}
			cli.print_record(&pointer, print).await?;
		},
	}
	Ok(())
}
