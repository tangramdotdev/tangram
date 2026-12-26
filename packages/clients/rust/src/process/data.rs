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
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Data {
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "is_false")]
	pub cacheable: bool,

	#[deser(default, skip_serializing_if = tg::process::Checksum::is_empty)]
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

	#[deser(default, skip_serializing_if = tg::Principal::is_root)]
	#[serde(default, skip_serializing_if = "tg::Principal::is_root")]
	#[tangram_serialize(default, id = 20, skip_serializing_if = "tg::Principal::is_root")]
	pub creator: tg::Principal,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 5, skip_serializing_if = "Option::is_none")]
	pub debug: Option<tg::process::Debug>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 6, skip_serializing_if = "Option::is_none")]
	pub error: Option<tg::Either<Box<tg::error::Data>, tg::error::Id>>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 7, skip_serializing_if = "Option::is_none")]
	pub exit: Option<u8>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 8, skip_serializing_if = "Option::is_none")]
	pub finished_at: Option<i64>,

	#[tangram_serialize(id = 9)]
	pub host: String,

	#[tangram_serialize(id = 22)]
	pub id: tg::process::Id,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 10, skip_serializing_if = "Option::is_none")]
	pub log: Option<tg::blob::Id>,

	#[deser(default, skip_serializing_if = Option::is_none, deserialize_as = deser::adapters::FromInto<tg::value::Data>)]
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

	#[deser(default, skip_serializing_if = tg::Principal::is_root)]
	#[serde(default, skip_serializing_if = "tg::Principal::is_root")]
	#[tangram_serialize(default, id = 21, skip_serializing_if = "tg::Principal::is_root")]
	pub owner: tg::Principal,

	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(default, id = 12, skip_serializing_if = "is_false")]
	pub retry: bool,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 13, skip_serializing_if = "Option::is_none")]
	pub sandbox: Option<tg::sandbox::Id>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 14, skip_serializing_if = "Option::is_none")]
	pub started_at: Option<i64>,

	#[tangram_serialize(id = 15)]
	pub status: tg::process::Status,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 16, skip_serializing_if = "is_default")]
	pub stderr: tg::process::Stdio,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 17, skip_serializing_if = "is_default")]
	pub stdin: tg::process::Stdio,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 18, skip_serializing_if = "is_default")]
	pub stdout: tg::process::Stdio,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 19, skip_serializing_if = "Option::is_none")]
	pub tty: Option<tg::process::Tty>,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Child {
	#[tangram_serialize(id = 1)]
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub cached: bool,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::Location>,

	#[tangram_serialize(id = 2)]
	pub process: tg::Named<tg::process::Id>,
}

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
