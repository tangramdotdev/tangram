use {
	super::{Cell, Table},
	tangram_client::prelude::*,
};

#[must_use]
pub fn group(data: &tg::group::Data) -> Table {
	Table::record([
		("ID", Cell::id(&data.id)),
		("Name", Cell::text(&data.name)),
		("Specifier", Cell::text(&data.specifier)),
		(
			"Parent",
			data.parent.as_ref().map_or_else(Cell::empty, Cell::id),
		),
	])
}

#[must_use]
pub fn organization(data: &tg::organization::Data) -> Table {
	Table::record([
		("ID", Cell::id(&data.id)),
		("Name", Cell::text(&data.name)),
		("Specifier", Cell::text(&data.specifier)),
	])
}

pub fn process(data: &tg::process::Data) -> tg::Result<Table> {
	let command = match &data.command.node {
		tg::Either::Left(command) => {
			let object = tg::command::Object::try_from_data(command.to_command_data())?;
			Cell::tgon(tg::Command::with_object(object).into())
		},
		tg::Either::Right(id) => Cell::id(id),
	};
	let output = match &data.output {
		Some(output) => Cell::tgon(tg::Value::try_from_data(output.node.clone())?),
		None => Cell::empty(),
	};
	let error = match data.error.as_ref().map(|error| &error.node) {
		Some(tg::Either::Left(error)) => Cell::tgon(tg::Error::try_from((**error).clone())?.into()),
		Some(tg::Either::Right(id)) => Cell::id(id),
		None => Cell::empty(),
	};
	let fields = [
		("Command", command),
		("Status", super::process::outcome(data)),
		("Host", Cell::text(&data.host)),
		("Created", Cell::timestamp(data.created_at)),
		(
			"Started",
			data.started_at.map_or_else(Cell::empty, Cell::timestamp),
		),
		(
			"Finished",
			data.finished_at.map_or_else(Cell::empty, Cell::timestamp),
		),
		("Exit", super::process::exit(data.exit)),
		("Output", output),
		("Error", error),
		("Cacheable", Cell::boolean(data.cacheable)),
		(
			"Sandbox",
			data.sandbox.as_ref().map_or_else(Cell::empty, Cell::id),
		),
		("Owner", Cell::text(&data.owner)),
	];
	Ok(Table::record(fields))
}

#[must_use]
pub fn sandbox(output: &tg::sandbox::get::Output) -> Table {
	let data = &output.data;
	Table::record([
		("ID", Cell::id(&data.id)),
		("Status", super::sandbox::status(data.status)),
		("Boot", Cell::number(data.boot)),
		("Owner", Cell::text(&data.owner)),
		(
			"Hostname",
			data.hostname.as_ref().map_or_else(Cell::empty, Cell::text),
		),
		(
			"Stopped",
			data.stopped_at.map_or_else(Cell::empty, Cell::timestamp),
		),
		(
			"Expires",
			data.expires_at.map_or_else(Cell::empty, Cell::timestamp),
		),
		(
			"TTL",
			data.time_to_live.map_or_else(Cell::empty, Cell::duration),
		),
	])
}

#[must_use]
pub fn tag(data: &tg::tag::Data) -> Table {
	Table::record([
		("ID", Cell::id(&data.id)),
		("Name", Cell::text(&data.name)),
		("Specifier", Cell::text(&data.specifier)),
		(
			"Parent",
			data.parent.as_ref().map_or_else(Cell::empty, Cell::id),
		),
		(
			"Target",
			match &data.target {
				tg::tag::data::Target::Object(id) => Cell::id(id),
				tg::tag::data::Target::Process(id) => Cell::id(id),
			},
		),
	])
}

#[must_use]
pub fn user(data: &tg::user::Data) -> Table {
	Table::record([
		("ID", Cell::id(&data.id)),
		("Name", Cell::text(&data.name)),
		("Specifier", Cell::text(&data.specifier)),
		("Emails", Cell::text(data.emails.join(", "))),
	])
}
