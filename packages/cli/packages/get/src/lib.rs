use {
	tangram_cli_core::{Cli, print::selection},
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
	/// Get the object's raw bytes.
	#[usage(long)]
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
	pub output: tangram_cli_core::print::OutputOptions,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,
	pub reference: tg::Reference,

	#[usage(flatten)]
	pub selection: tangram_cli_core::print::selection::get::Args,
	#[usage(flatten)]
	pub time_to_live: tangram_cli_reference::TimeToLive,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

	args.locations.set_from_reference_if_unset(&args.reference);
	let reference = args.locations.apply_to_reference(&args.reference);
	let arg = tg::resolve::Arg {
		cached: args.cached,
		time_to_live: args.time_to_live.get(),
		..Default::default()
	};
	let referent = tangram_cli_reference::resolve_with_arg(cli, &reference, arg)
		.await?
		.referent;

	print_get_output(cli, args, referent).await
}

pub(crate) async fn print_get_output(
	cli: &mut Cli,
	args: Args,
	referent: tg::Referent<tg::resolve::Edge>,
) -> tg::Result<()> {
	let locations = args
		.locations
		.get_for_options(&referent)
		.map_or_default(tangram_cli_core::location::Args::with_location);
	let mut print = args.print;
	cli.print_info_referent(&referent);
	let kind = match referent.node() {
		tg::resolve::Edge::Id(id) => Some(id.kind()),
		tg::resolve::Edge::Pointer(_) => None,
	};
	match kind {
		Some(tg::id::Kind::Group | tg::id::Kind::Secret) => {
			selection::group::Args::default().apply(&mut print)?;
		},
		Some(tg::id::Kind::Organization) => {
			selection::organization::Args::default().apply(&mut print)?;
		},
		Some(tg::id::Kind::Process) => selection::process::Args::default().apply(&mut print)?,
		Some(tg::id::Kind::Sandbox) => selection::sandbox::Args::default().apply(&mut print)?,
		Some(tg::id::Kind::Tag) => selection::tag::Args::default().apply(&mut print)?,
		Some(tg::id::Kind::User) => selection::user::Args::default().apply(&mut print)?,
		_ if print.selection.is_explicit() => {
			return Err(tg::error!("the reference does not have selectable fields"));
		},
		_ => (),
	}

	if kind.is_some_and(|kind| {
		matches!(
			kind,
			tg::id::Kind::Blob
				| tg::id::Kind::Directory
				| tg::id::Kind::File
				| tg::id::Kind::Symlink
				| tg::id::Kind::Graph
				| tg::id::Kind::Command
				| tg::id::Kind::Error
		)
	}) {
		let object = referent.try_map::<tg::object::Id, _>(|node| match node {
			tg::resolve::Edge::Id(id) => id.try_into(),
			tg::resolve::Edge::Pointer(_) => unreachable!(),
		})?;
		let options = tangram_cli_object::get::Options {
			availability: args.availability,
			bytes: args.bytes,
			locations: args.locations,
			metadata: args.metadata,
			output: args.output,
			print,
		};
		tangram_cli_object::get::run_inner(cli, object, options).await?;

		return Ok(());
	}
	if kind == Some(tg::id::Kind::Process) {
		let process = referent.try_map::<tg::process::Id, _>(|node| match node {
			tg::resolve::Edge::Id(id) => id.try_into(),
			tg::resolve::Edge::Pointer(_) => unreachable!(),
		})?;
		let options = tangram_cli_process::get::Options {
			availability: args.availability,
			locations: locations.clone(),
			metadata: args.metadata,
			output: args.output,
			print,
		};
		tangram_cli_process::get::run_inner(cli, process, options).await?;

		return Ok(());
	}
	match referent.node {
		tg::resolve::Edge::Id(id) => match id.kind() {
			tg::id::Kind::User => {
				let client = cli.client().await?;
				let arg = tg::user::get::Arg {
					cached: args.cached,
					location: locations.get(),
					time_to_live: args.time_to_live.get(),
				};
				let user = tg::user::Selector::Id(id.try_into()?);
				let user = client
					.try_get_user(&user, arg)
					.await
					.map_err(|error| tg::error!(!error, user = %user, "failed to get the user"))?
					.ok_or_else(|| tg::error!(user = %user, "failed to find the user"))?;
				args.output.apply(&mut print, &user)?;
				cli.print_record(&user.data, print).await?;
			},
			tg::id::Kind::Group => {
				let client = cli.client().await?;
				let arg = tg::group::get::Arg {
					cached: args.cached,
					location: locations.get(),
					time_to_live: args.time_to_live.get(),
				};
				let group = tg::group::Selector::Id(id.try_into()?);
				let group = client
					.try_get_group(&group, arg)
					.await
					.map_err(|error| tg::error!(!error, group = %group, "failed to get the group"))?
					.ok_or_else(|| tg::error!(group = %group, "failed to find the group"))?;
				args.output.apply(&mut print, &group)?;
				cli.print_record(&group.data, print).await?;
			},
			tg::id::Kind::Organization => {
				let client = cli.client().await?;
				let arg = tg::organization::get::Arg {
					cached: args.cached,
					location: locations.get(),
					time_to_live: args.time_to_live.get(),
				};
				let organization = tg::organization::Selector::Id(id.try_into()?);
				let organization = client
					.try_get_organization(&organization, arg)
					.await
					.map_err(
						|error| tg::error!(!error, organization = %organization, "failed to get the organization"),
					)?
					.ok_or_else(
						|| tg::error!(organization = %organization, "failed to find the organization"),
					)?;
				args.output.apply(&mut print, &organization)?;
				cli.print_record(&organization.data, print).await?;
			},
			tg::id::Kind::Secret => {
				let client = cli.client().await?;
				let arg = tg::secret::get::Arg {
					checksum: None,
					location: locations.get(),
				};
				let secret = tg::secret::Selector::Id(id.try_into()?);
				let secret = client
					.try_get_secret(&secret, arg)
					.await
					.map_err(
						|error| tg::error!(!error, secret = %secret, "failed to get the secret"),
					)?
					.ok_or_else(|| tg::error!(secret = %secret, "failed to find the secret"))?;
				args.output.apply(&mut print, &secret)?;
				cli.print_record(&secret.data, print).await?;
			},
			tg::id::Kind::Tag => {
				let client = cli.client().await?;
				let arg = tg::tag::get::Arg {
					cached: args.cached,
					location: locations.get(),
					time_to_live: args.time_to_live.get(),
				};
				let tag = tg::tag::Selector::Id(id.try_into()?);
				let tag = client
					.try_get_tag(&tag, arg)
					.await
					.map_err(|error| tg::error!(!error, tag = %tag, "failed to get the tag"))?
					.ok_or_else(|| tg::error!(tag = %tag, "failed to find the tag"))?;
				args.output.apply(&mut print, &tag)?;
				cli.print_record(&tag.data, print).await?;
			},
			tg::id::Kind::Sandbox => {
				let options = tg::referent::Options {
					..Default::default()
				};
				let sandbox = tg::Referent::new(id.try_into()?, options);
				let args = tangram_cli_sandbox::get::Args {
					cached: args.cached,
					locations,
					output: args.output,
					print,
					sandbox,
					selection: tangram_cli_core::print::selection::sandbox::Args::default(),
					time_to_live: args.time_to_live,
				};
				tangram_cli_sandbox::get::run(cli, args).await?;
			},
			_ => {
				cli.print_record(&id, print).await?;
			},
		},
		tg::get::Node::Pointer(pointer) => {
			cli.print_record(&pointer, print).await?;
		},
	}
	Ok(())
}
