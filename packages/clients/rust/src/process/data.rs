use {
	crate::prelude::*,
	tangram_util::serde::{is_default, is_false},
};

mod command;
#[cfg(test)]
mod tests;

pub use command::CommandExt;

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Data {
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "is_false")]
	pub cacheable: bool,

	#[serde(default, skip_serializing_if = "tg::process::Checksum::is_empty")]
	#[tangram_serialize(
		default,
		id = 1,
		skip_serializing_if = "tg::process::Checksum::is_empty"
	)]
	pub checksum: tg::process::Checksum,

	#[tangram_serialize(id = 3)]
	pub command: tg::Either<Box<tg::command::Data>, tg::command::Id>,

	#[tangram_serialize(id = 4)]
	pub created_at: i64,

	#[serde(default, skip_serializing_if = "tg::Principal::is_root")]
	#[tangram_serialize(default, id = 20, skip_serializing_if = "tg::Principal::is_root")]
	pub creator: tg::Principal,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 5, skip_serializing_if = "Option::is_none")]
	pub debug: Option<tg::process::Debug>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 6, skip_serializing_if = "Option::is_none")]
	pub error: Option<tg::Either<Box<tg::error::Data>, tg::error::Id>>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 7, skip_serializing_if = "Option::is_none")]
	pub exit: Option<u8>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 8, skip_serializing_if = "Option::is_none")]
	pub finished_at: Option<i64>,

	#[tangram_serialize(id = 9)]
	pub host: String,

	#[tangram_serialize(id = 22)]
	pub id: tg::process::Id,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 10, skip_serializing_if = "Option::is_none")]
	pub log: Option<tg::blob::Id>,

	#[serde(
		default,
		skip_serializing_if = "Option::is_none",
		with = "serde_with::rust::unwrap_or_skip"
	)]
	#[tangram_serialize(
		default,
		id = 11,
		skip_serializing_if = "Option::is_none",
		with = "tangram_serialize::with::unwrap_or_skip"
	)]
	pub output: Option<tg::value::Data>,

	#[serde(default, skip_serializing_if = "tg::Principal::is_root")]
	#[tangram_serialize(default, id = 21, skip_serializing_if = "tg::Principal::is_root")]
	pub owner: tg::Principal,

	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(default, id = 12, skip_serializing_if = "is_false")]
	pub retry: bool,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 13, skip_serializing_if = "Option::is_none")]
	pub sandbox: Option<tg::sandbox::Id>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 14, skip_serializing_if = "Option::is_none")]
	pub started_at: Option<i64>,

	#[tangram_serialize(id = 15)]
	pub status: tg::process::Status,

	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 16, skip_serializing_if = "is_default")]
	pub stderr: tg::process::Stdio,

	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 17, skip_serializing_if = "is_default")]
	pub stdin: tg::process::Stdio,

	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 18, skip_serializing_if = "is_default")]
	pub stdout: tg::process::Stdio,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 19, skip_serializing_if = "Option::is_none")]
	pub tty: Option<tg::process::Tty>,
}

#[serde_with::serde_as]
#[derive(serde::Deserialize)]
#[serde(remote = "Data", deny_unknown_fields)]
pub(crate) struct DataArg {
	#[serde(default)]
	cacheable: bool,

	#[serde_as(deserialize_as = "crate::process::checksum::ChecksumArg")]
	#[serde(default)]
	checksum: tg::process::Checksum,

	#[serde_as(deserialize_as = "tg::Either<Box<crate::command::data::CommandArg>, _>")]
	command: tg::Either<Box<tg::command::Data>, tg::command::Id>,

	created_at: i64,

	#[serde(default)]
	creator: tg::Principal,

	#[serde_as(deserialize_as = "Option<crate::process::debug::DebugArg>")]
	#[serde(default)]
	debug: Option<tg::process::Debug>,

	#[serde_as(deserialize_as = "Option<tg::Either<Box<crate::error::data::ErrorArg>, _>>")]
	#[serde(default)]
	error: Option<tg::Either<Box<tg::error::Data>, tg::error::Id>>,

	#[serde(default)]
	exit: Option<u8>,

	#[serde(default)]
	finished_at: Option<i64>,

	host: String,

	id: tg::process::Id,

	#[serde(default)]
	log: Option<tg::blob::Id>,

	#[serde(
		default,
		deserialize_with = "crate::value::data::DataArg::deserialize_optional"
	)]
	output: Option<tg::value::Data>,

	#[serde(default)]
	owner: tg::Principal,

	#[serde(default)]
	retry: bool,

	#[serde(default)]
	sandbox: Option<tg::sandbox::Id>,

	#[serde(default)]
	started_at: Option<i64>,

	status: tg::process::Status,

	#[serde(default)]
	stderr: tg::process::Stdio,

	#[serde(default)]
	stdin: tg::process::Stdio,

	#[serde(default)]
	stdout: tg::process::Stdio,

	#[serde_as(deserialize_as = "Option<crate::process::tty::TtyArg>")]
	#[serde(default)]
	tty: Option<tg::process::Tty>,
}

crate::request::deserialize_as!(DataArg, Data);

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Child {
	#[tangram_serialize(id = 1)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub cached: bool,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::Location>,

	#[tangram_serialize(id = 2)]
	pub process: tg::Named<tg::process::Id>,
}

#[serde_with::serde_as]
#[derive(serde::Deserialize)]
#[serde(remote = "Child", deny_unknown_fields)]
pub(crate) struct ChildArg {
	#[serde(default)]
	cached: bool,

	#[serde(default)]
	location: Option<tg::Location>,

	#[serde_as(deserialize_as = "crate::named::NamedArg<_>")]
	process: tg::Named<tg::process::Id>,
}

crate::request::deserialize_as!(ChildArg, Child);

impl Data {
	pub fn validate_id(&self, id: &tg::process::Id) -> tg::Result<()> {
		if self.id != *id {
			return Err(tg::error!(%id, actual = %self.id, "the process data has the wrong id"));
		}
		Ok(())
	}

	#[must_use]
	pub fn without_location(mut self) -> Self {
		self.command = self
			.command
			.map_left(|command| Box::map(command, tg::command::Data::without_location));
		self.error = self
			.error
			.map(|error| error.map_left(|data| Box::map(data, tg::error::Data::without_location)));
		self.output = self.output.map(tg::value::Data::without_location);

		self
	}

	pub fn set_error(&mut self, error: Option<tg::Either<tg::error::Data, tg::error::Id>>) {
		self.error = error.map(|error| error.map_left(Box::new));
	}

	#[must_use]
	pub fn error(&self) -> Option<tg::Either<tg::error::Data, tg::error::Id>> {
		self.error.clone().map(|error| error.map_left(|data| *data))
	}
}

impl Child {
	#[must_use]
	pub fn without_location(mut self) -> Self {
		self.location = None;

		self
	}
}
