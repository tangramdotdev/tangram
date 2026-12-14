use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Get usage for a user or organization.
///
/// Usage includes all regions of the selected server unless a specific region is selected with --location.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub period: PeriodArgs,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	pub selector: Option<tg::Referent<tg::Selector<tg::Id>>>,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct PeriodArgs {
	/// Get usage for a UTC day in YYYY-MM-DD format.
	#[usage(long, conflicts = ["--hour", "--month", "--week"])]
	pub day: Option<String>,

	/// Get usage for a UTC hour as an hour-aligned RFC 3339 timestamp.
	#[usage(long, conflicts = ["--day", "--month", "--week"])]
	pub hour: Option<String>,

	/// Get usage for a UTC month in YYYY-MM format.
	#[usage(long, conflicts = ["--day", "--hour", "--week"])]
	pub month: Option<String>,

	/// Get usage for an ISO week in YYYY-Www format.
	#[usage(long, conflicts = ["--day", "--hour", "--month"])]
	pub week: Option<String>,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let location = args.location.get();
	let mut arg = tg::usage::Arg::from(args.period);
	arg.location = location;
	let usage = if let Some(selector) = args.selector {
		arg.location = args.location.get_for_options(&selector);
		arg.tokens = selector.options.tokens;
		match selector.node {
			tg::Selector::Id(id) => match id.kind() {
				tg::id::Kind::Organization => {
					client
						.try_get_organization_usage(
							&tg::organization::Selector::Id(id.try_into()?),
							arg.clone(),
						)
						.await?
				},
				tg::id::Kind::User => {
					client
						.try_get_user_usage(
							Some(&tg::user::Selector::Id(id.try_into()?)),
							arg.clone(),
						)
						.await?
				},
				_ => return Err(tg::error!("expected a user or organization selector")),
			},
			tg::Selector::Specifier(specifier) => {
				let user = tg::user::Selector::Specifier(specifier.clone());
				let usage = client.try_get_user_usage(Some(&user), arg.clone()).await?;
				if usage.is_some() {
					usage
				} else {
					let organization = tg::organization::Selector::Specifier(specifier);
					client
						.try_get_organization_usage(&organization, arg)
						.await?
				}
			},
		}
	} else {
		client.try_get_user_usage(None, arg).await?
	};
	let usage = usage.ok_or_else(|| tg::error!("failed to find the usage account"))?;
	cli.print_table(&usage, args.print, |usage| Ok(render(usage)))
		.await?;

	Ok(())
}

impl From<PeriodArgs> for tg::usage::Arg {
	fn from(value: PeriodArgs) -> Self {
		Self {
			day: value.day,
			hour: value.hour,
			location: None,
			month: value.month,
			tokens: tg::authorization::Tokens::default(),
			week: value.week,
		}
	}
}

#[must_use]
pub fn render(usage: &tg::usage::Output) -> Table {
	Table::record([
		("Account", Cell::id(&usage.account)),
		("Start", Cell::text(usage.period.start)),
		("End", Cell::text(usage.period.end)),
		("Object-hours", Cell::number(usage.object_count)),
		("Byte-hours", Cell::number(usage.object_size)),
		("Process-hours", Cell::number(usage.process_count)),
		("Sandboxes", Cell::number(usage.sandbox_count)),
		(
			"CPU consumption",
			Cell::number(usage.sandbox_cpu_consumption),
		),
		(
			"CPU reservation",
			Cell::number(usage.sandbox_cpu_reservation),
		),
		(
			"Memory consumption",
			Cell::number(usage.sandbox_memory_consumption),
		),
		(
			"Memory reservation",
			Cell::number(usage.sandbox_memory_reservation),
		),
		(
			"Storage consumption",
			Cell::number(usage.sandbox_storage_consumption),
		),
		(
			"Storage reservation",
			Cell::number(usage.sandbox_storage_reservation),
		),
	])
}
