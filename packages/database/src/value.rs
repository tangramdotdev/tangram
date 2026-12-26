use bytes::Bytes;

mod adapter;

pub use self::{
	adapter::Deser,
	deserialize::{Deserialize, DeserializeAs, FromStr},
	duration::DurationSeconds,
	json::Json,
	serialize::Serialize,
};

pub mod deserialize;
pub mod duration;
pub mod json;
pub mod serialize;

#[derive(
	Clone,
	Debug,
	PartialEq,
	derive_more::From,
	derive_more::IsVariant,
	derive_more::TryInto,
	derive_more::TryUnwrap,
	deser::Deserialize,
	deser::Serialize,
)]
#[deser(untagged)]
#[try_unwrap(ref)]
pub enum Value {
	Null,
	Integer(i64),
	Real(f64),
	Text(String),
	Blob(Bytes),
}
