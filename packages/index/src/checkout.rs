use {
	futures::FutureExt as _, std::time::Duration, tangram_client::prelude::*,
	tangram_util::serde::is_default,
};

pub mod delete;
pub mod put;
pub mod tokens;
pub mod touch;

#[derive(
	Clone, Debug, Eq, PartialEq, tangram_serialize::Deserialize, tangram_serialize::Serialize,
)]
pub struct Checkout {
	#[tangram_serialize(id = 2)]
	pub put: [u8; 16],

	#[tangram_serialize(default, id = 0, skip_serializing_if = "is_default")]
	pub reference_count: u64,

	#[tangram_serialize(default, id = 1, skip_serializing_if = "is_default")]
	pub touched_at: i64,
}

pub trait Index {
	fn get_checkout_tokens(
		&self,
		id: &tg::Id,
		now: i64,
	) -> impl Future<Output = tg::Result<tg::authorization::Tokens>> + Send;

	fn try_get_checkouts(
		&self,
		ids: &[tg::Id],
	) -> impl Future<Output = tg::Result<Vec<Option<crate::checkout::Checkout>>>> + Send;

	fn try_get_checkout(
		&self,
		id: &tg::Id,
	) -> impl Future<Output = tg::Result<Option<crate::checkout::Checkout>>> + Send {
		self.try_get_checkouts(std::slice::from_ref(id))
			.map(|result| result.map(|mut output| output.pop().unwrap()))
	}

	fn touch_checkouts(
		&self,
		ids: &[tg::Id],
		touched_at: i64,
		time_to_touch: Duration,
	) -> impl Future<Output = tg::Result<Vec<Option<crate::checkout::Checkout>>>> + Send;

	fn touch_checkout(
		&self,
		id: &tg::Id,
		touched_at: i64,
		time_to_touch: Duration,
	) -> impl Future<Output = tg::Result<Option<crate::checkout::Checkout>>> + Send {
		self.touch_checkouts(std::slice::from_ref(id), touched_at, time_to_touch)
			.map(|result| result.map(|mut output| output.pop().unwrap()))
	}
}

impl Checkout {
	pub fn serialize(&self) -> tg::Result<Vec<u8>> {
		tangram_serialize::to_vec(self)
			.map_err(|error| tg::error!(!error, "failed to serialize the checkout"))
	}

	pub fn deserialize(bytes: &[u8]) -> tg::Result<Self> {
		tangram_serialize::from_slice(bytes)
			.map_err(|error| tg::error!(!error, "failed to deserialize the checkout"))
	}
}
