use {
	tangram_cli_core::{Cli, print::Format},
	tangram_client::prelude::*,
	usage_rs as usage,
};

pub mod resolve;

/// Get a reference.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Get the availability.
	#[usage(long)]
	pub availability: bool,
	/// Write the serialized bytes of an object to stdout.
	#[usage(long, conflicts = ["--blobs", "--compact", "--depth", "--json", "--pretty", "--print", "--raw", "--table"])]
	pub bytes: bool,
	/// Only use cached remote results. Do not fetch from remotes.
	#[usage(long)]
	pub cached: bool,
	#[usage(flatten)]
	pub locations: tangram_cli_core::location::Args,
	/// Get the metadata.
	#[usage(long)]
	pub metadata: bool,
	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,
	pub reference: tg::Reference,

	#[usage(flatten)]
	pub selection: Fields,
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
	output,
	owner,
	parent,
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
	target,
	time_to_live,
	time_to_stop,
	tty,
	usage
);

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

	args.locations.set_from_reference_if_unset(&args.reference);
	let reference = args.locations.apply_to_reference(&args.reference);
	let arg = tg::resolve::Arg {
		cached: args.cached,
		time_to_live: args.time_to_live.get(),
		..Default::default()
	};
	let output = tangram_cli_reference::get_with_arg(cli, &reference, arg).await?;

	print_get_output(cli, args, output).await
}

pub(crate) async fn print_get_output(
	cli: &mut Cli,
	args: Args,
	output: tg::get::Output,
) -> tg::Result<()> {
	let referent = &output.referent;
	let locations = args
		.locations
		.get_for_options(referent)
		.map_or_default(tangram_cli_core::location::Args::with_location);
	let mut print = args.print;
	if !print.raw {
		cli.print_info_referent(referent);
	}
	let kind = match referent.node() {
		tg::resolve::Edge::Id(id) => Some(id.kind()),
		tg::resolve::Edge::Pointer(_) => None,
	};
	match kind {
		Some(tg::id::Kind::Group) => {
			tangram_cli_group::get::Fields::default().apply(&mut print)?;
		},
		Some(tg::id::Kind::Organization) => {
			tangram_cli_organization::get::Fields::default().apply(&mut print)?;
		},
		Some(tg::id::Kind::Process) => {
			tangram_cli_process::get::Fields::default().apply(&mut print)?;
		},
		Some(tg::id::Kind::Sandbox) => {
			tangram_cli_sandbox::get::Fields::default().apply(&mut print)?;
		},
		Some(tg::id::Kind::Secret) => {
			tangram_cli_secret::get::Fields::default().apply(&mut print)?;
		},
		Some(tg::id::Kind::Tag) => {
			tangram_cli_tag::get::Fields::default().apply(&mut print)?;
		},
		Some(tg::id::Kind::User) => {
			tangram_cli_user::get::Fields::default().apply(&mut print)?;
		},
		_ if print.selection.is_explicit() => {
			return Err(tg::error!("the reference does not have selectable fields"));
		},
		_ => (),
	}

	if kind.is_some_and(|kind| kind.is_object()) {
		if !print.raw && !matches!(print.format(), None | Some(Format::Tgon)) {
			return Err(tg::error!(
				"expected --print=tgon, --bytes or --raw for an object"
			));
		}
		let object = output
			.referent
			.try_map::<tg::object::Id, _>(|node| match node {
				tg::get::Node::Id(id) => id.try_into(),
				tg::get::Node::Pointer(_) => unreachable!(),
			})?;
		let options = tangram_cli_object::get::Options {
			availability: args.availability,
			blobs: print.blobs,
			bytes: args.bytes,
			depth: print.depth,
			locations: args.locations,
			metadata: args.metadata,
			raw: print.raw,
			style: print.style,
		};
		tangram_cli_object::get::run_inner(cli, object, options).await?;

		return Ok(());
	}
	if args.bytes {
		return Err(tg::error!("--bytes requires an object"));
	}
	if kind == Some(tg::id::Kind::Process) {
		let process = output
			.referent
			.try_map::<tg::process::Id, _>(|node| match node {
				tg::get::Node::Id(id) => id.try_into(),
				tg::get::Node::Pointer(_) => unreachable!(),
			})?;
		let options = tangram_cli_process::get::Options {
			availability: args.availability,
			locations: locations.clone(),
			metadata: args.metadata,
			print,
		};
		tangram_cli_process::get::run_inner(cli, process, options).await?;

		return Ok(());
	}
	match referent.node() {
		tg::get::Node::Id(id) => match id.kind() {
			tg::id::Kind::User => {
				let client = cli.client().await?;
				let arg = tg::user::get::Arg {
					cached: args.cached,
					location: locations.get(),
					time_to_live: args.time_to_live.get(),
				};
				let user = tg::user::Selector::Id(id.clone().try_into()?);
				let user = client
					.try_get_user(&user, arg)
					.await
					.map_err(|error| tg::error!(!error, user = %user, "failed to get the user"))?
					.ok_or_else(|| tg::error!(user = %user, "failed to find the user"))?;
				if print.raw {
					return Cli::print_raw(&user).await;
				}
				cli.print_record(&user.data, print).await?;
			},
			tg::id::Kind::Group => {
				let client = cli.client().await?;
				let arg = tg::group::get::Arg {
					cached: args.cached,
					location: locations.get(),
					time_to_live: args.time_to_live.get(),
				};
				let group = tg::group::Selector::Id(id.clone().try_into()?);
				let group = client
					.try_get_group(&group, arg)
					.await
					.map_err(|error| tg::error!(!error, group = %group, "failed to get the group"))?
					.ok_or_else(|| tg::error!(group = %group, "failed to find the group"))?;
				if print.raw {
					return Cli::print_raw(&group).await;
				}
				cli.print_record(&group.data, print).await?;
			},
			tg::id::Kind::Organization => {
				let client = cli.client().await?;
				let arg = tg::organization::get::Arg {
					cached: args.cached,
					location: locations.get(),
					time_to_live: args.time_to_live.get(),
				};
				let organization = tg::organization::Selector::Id(id.clone().try_into()?);
				let organization = client
					.try_get_organization(&organization, arg)
					.await
					.map_err(
						|error| tg::error!(!error, organization = %organization, "failed to get the organization"),
					)?
					.ok_or_else(
						|| tg::error!(organization = %organization, "failed to find the organization"),
					)?;
				if print.raw {
					return Cli::print_raw(&organization).await;
				}
				cli.print_record(&organization.data, print).await?;
			},
			tg::id::Kind::Secret => {
				let client = cli.client().await?;
				let arg = tg::secret::get::Arg {
					checksum: None,
					location: locations.get(),
				};
				let secret = tg::secret::Selector::Id(id.clone().try_into()?);
				let secret = client
					.try_get_secret(&secret, arg)
					.await
					.map_err(
						|error| tg::error!(!error, secret = %secret, "failed to get the secret"),
					)?
					.ok_or_else(|| tg::error!(secret = %secret, "failed to find the secret"))?;
				if print.raw {
					return Cli::print_raw(&secret).await;
				}
				cli.print_record(&secret.data, print).await?;
			},
			tg::id::Kind::Tag => {
				let client = cli.client().await?;
				let arg = tg::tag::get::Arg {
					cached: args.cached,
					location: locations.get(),
					time_to_live: args.time_to_live.get(),
				};
				let tag = tg::tag::Selector::Id(id.clone().try_into()?);
				let tag = client
					.try_get_tag(&tag, arg)
					.await
					.map_err(|error| tg::error!(!error, tag = %tag, "failed to get the tag"))?
					.ok_or_else(|| tg::error!(tag = %tag, "failed to find the tag"))?;
				if print.raw {
					return Cli::print_raw(&tag).await;
				}
				cli.print_record(&tag.data, print).await?;
			},
			tg::id::Kind::Sandbox => {
				let options = tg::referent::Options {
					..Default::default()
				};
				let sandbox = tg::Referent::new(id.clone().try_into()?, options);
				let args = tangram_cli_sandbox::get::Args {
					cached: args.cached,
					locations,
					print,
					sandbox,
					selection: tangram_cli_sandbox::get::Fields::default(),
					time_to_live: args.time_to_live,
				};
				tangram_cli_sandbox::get::run(cli, args).await?;
			},
			_ if print.raw => return Cli::print_raw(&output).await,
			_ => {
				cli.print_record(id, print).await?;
			},
		},
		tg::get::Node::Pointer(_) if print.raw => return Cli::print_raw(&output).await,
		tg::get::Node::Pointer(pointer) => {
			cli.print_record(pointer, print).await?;
		},
	}
	Ok(())
}
