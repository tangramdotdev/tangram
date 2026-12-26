use {
	crate::prelude::*,
	serde_with::{DurationSecondsWithFrac, serde_as},
	std::time::Duration,
	tangram_util::serde::is_default,
};

#[serde_as]
#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Data {
	/// The resources allocated to this boot by the runner.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 18, skip_serializing_if = "Option::is_none")]
	pub allocation: Option<tg::runner::Capacity>,

	/// The number of times the sandbox has started after its creation.
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 14, skip_serializing_if = "is_default")]
	pub boot: u64,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub cpu: Option<tg::sandbox::Cpu>,

	#[serde(default, skip_serializing_if = "tg::Principal::is_root")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "tg::Principal::is_root")]
	pub creator: tg::Principal,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 13, skip_serializing_if = "Option::is_none")]
	pub error: Option<tg::Either<tg::error::Data, tg::error::Id>>,

	/// The time, in seconds since the epoch, after which the stopped sandbox is destroyed, which is its last use plus its ttl.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 16, skip_serializing_if = "Option::is_none")]
	pub expires_at: Option<i64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "Option::is_none")]
	pub hostname: Option<String>,

	#[tangram_serialize(id = 3)]
	pub id: tg::sandbox::Id,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 5, skip_serializing_if = "Option::is_none")]
	pub memory: Option<tg::sandbox::Resource<u64>>,

	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[tangram_serialize(default, id = 6, skip_serializing_if = "Vec::is_empty")]
	pub mounts: Vec<tg::sandbox::Mount>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 7, skip_serializing_if = "Option::is_none")]
	pub network: Option<tg::sandbox::Network>,

	#[serde(default, skip_serializing_if = "tg::Principal::is_root")]
	#[tangram_serialize(default, id = 8, skip_serializing_if = "tg::Principal::is_root")]
	pub owner: tg::Principal,

	#[tangram_serialize(id = 9)]
	pub status: tg::sandbox::Status,

	/// The time, in seconds since the epoch, at which the sandbox last stopped.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 17, skip_serializing_if = "Option::is_none")]
	pub stopped_at: Option<i64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 12, skip_serializing_if = "Option::is_none")]
	pub storage: Option<tg::sandbox::Resource<u64>>,

	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[tangram_serialize(
		deserialize_with = "super::get::deserialize_duration",
		id = 10,
		serialize_with = "super::get::serialize_duration"
	)]
	pub time_to_live: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[tangram_serialize(
		deserialize_with = "super::get::deserialize_duration",
		id = 15,
		serialize_with = "super::get::serialize_duration"
	)]
	pub time_to_stop: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 11, skip_serializing_if = "Option::is_none")]
	pub usage: Option<Usage>,
}

#[serde_with::serde_as]
#[derive(serde::Deserialize)]
#[serde(remote = "Data", deny_unknown_fields)]
pub(crate) struct DataArg {
	#[serde_as(deserialize_as = "Option<crate::runner::CapacityArg>")]
	#[serde(default)]
	allocation: Option<tg::runner::Capacity>,

	#[serde(default)]
	boot: u64,

	#[serde_as(deserialize_as = "Option<crate::sandbox::ResourceArg>")]
	#[serde(default)]
	cpu: Option<tg::sandbox::Cpu>,

	#[serde(default)]
	creator: tg::Principal,

	#[serde_as(deserialize_as = "Option<tg::Either<crate::error::data::ErrorArg, _>>")]
	#[serde(default)]
	error: Option<tg::Either<tg::error::Data, tg::error::Id>>,

	#[serde(default)]
	expires_at: Option<i64>,

	#[serde(default)]
	hostname: Option<String>,

	id: tg::sandbox::Id,

	#[serde_as(deserialize_as = "Option<crate::sandbox::ResourceArg>")]
	#[serde(default)]
	memory: Option<tg::sandbox::Resource<u64>>,

	#[serde(default)]
	mounts: Vec<tg::sandbox::Mount>,

	#[serde_as(deserialize_as = "Option<crate::sandbox::NetworkArg>")]
	#[serde(default)]
	network: Option<tg::sandbox::Network>,

	#[serde(default)]
	owner: tg::Principal,

	status: tg::sandbox::Status,

	#[serde(default)]
	stopped_at: Option<i64>,

	#[serde_as(deserialize_as = "Option<crate::sandbox::ResourceArg>")]
	#[serde(default)]
	storage: Option<tg::sandbox::Resource<u64>>,

	#[serde(alias = "ttl", default)]
	#[serde_as(deserialize_as = "Option<DurationSecondsWithFrac>")]
	time_to_live: Option<Duration>,

	#[serde(default)]
	#[serde_as(deserialize_as = "Option<DurationSecondsWithFrac>")]
	time_to_stop: Option<Duration>,

	#[serde_as(deserialize_as = "Option<crate::sandbox::UsageArg>")]
	#[serde(default)]
	usage: Option<Usage>,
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
pub struct Usage {
	/// Hardware thread-milliseconds.
	#[tangram_serialize(id = 0)]
	pub cpu: ResourceUsage,

	/// The integral of actual memory use in mebibyte-milliseconds.
	#[tangram_serialize(id = 1)]
	pub memory: ResourceUsage,

	#[tangram_serialize(id = 2)]
	pub storage: ResourceUsage,
}

#[serde_with::serde_as]
#[derive(serde::Deserialize)]
#[serde(remote = "Usage", deny_unknown_fields)]
pub(crate) struct UsageArg {
	#[serde_as(deserialize_as = "crate::sandbox::ResourceUsageArg")]
	cpu: ResourceUsage,

	#[serde_as(deserialize_as = "crate::sandbox::ResourceUsageArg")]
	memory: ResourceUsage,

	#[serde_as(deserialize_as = "crate::sandbox::ResourceUsageArg")]
	storage: ResourceUsage,
}

crate::request::deserialize_as!(UsageArg, Usage);

/// Resource time charged for a reservation and for consumption above it.
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	Eq,
	PartialEq,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct ResourceUsage {
	#[tangram_serialize(id = 0)]
	pub consumption: u64,

	#[tangram_serialize(id = 1)]
	pub reservation: u64,
}

#[derive(serde::Deserialize)]
#[serde(remote = "ResourceUsage", deny_unknown_fields)]
pub(crate) struct ResourceUsageArg {
	consumption: u64,
	reservation: u64,
}

crate::request::deserialize_as!(ResourceUsageArg, ResourceUsage);
