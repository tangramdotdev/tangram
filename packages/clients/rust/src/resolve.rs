use {
	crate::prelude::*,
	futures::Stream,
	std::pin::pin,
	tangram_futures::stream::TryExt as _,
	tangram_util::deser::{ValueOrString, is_default, is_false},
};

pub const TANGRAM_CONTENT_TYPE: &str = "application/vnd.tangram.resolve";

#[derive(Clone, Debug, Default, deser::Deserialize, deser::Serialize)]
pub struct Arg {
	#[deser(as = ValueOrString)]
	#[deser(default, skip_serializing_if = is_false)]
	pub cached: bool,

	#[deser(default, skip_serializing_if = is_default)]
	pub checkin: tg::checkin::Options,

	#[deser(flatten)]
	pub options: tg::reference::Options,

	#[deser(alias = "ttl", default, skip_serializing_if = is_default)]
	pub time_to_live: tg::remote::cache::TimeToLive,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Output {
	#[tangram_serialize(id = 0)]
	pub referent: tg::Referent,
}

impl tg::Reference {
	pub async fn resolve(&self) -> tg::Result<tg::Referent> {
		let instance = tg::instance()?;
		self.resolve_with_instance(instance).await
	}

	pub async fn resolve_with_instance<I>(&self, instance: &I) -> tg::Result<tg::Referent>
	where
		I: tg::Instance,
	{
		self.try_resolve_with_instance(instance)
			.await?
			.ok_or_else(|| tg::error!("failed to resolve the reference"))
	}

	pub async fn try_resolve(&self) -> tg::Result<Option<tg::Referent>> {
		let instance = tg::instance()?;
		self.try_resolve_with_instance(instance).await
	}

	pub async fn try_resolve_with_instance<I>(
		&self,
		instance: &I,
	) -> tg::Result<Option<tg::Referent>>
	where
		I: tg::Instance,
	{
		let arg = tg::resolve::Arg::default();
		let stream = instance
			.try_resolve(self, arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to resolve the reference stream"))?;
		let stream = pin!(stream);
		let Some(event) = stream.try_last().await? else {
			return Ok(None);
		};
		let output = event
			.try_unwrap_output()
			.ok()
			.ok_or_else(|| tg::error!("expected the output"))?;
		let referent = output.map(|output| output.referent);

		Ok(referent)
	}
}

impl tg::Session {
	pub async fn try_resolve(
		&self,
		reference: &tg::Reference,
		mut arg: tg::resolve::Arg,
	) -> tg::Result<
		impl Stream<Item = tg::Result<tg::progress::Event<Option<tg::resolve::Output>>>>
		+ Send
		+ 'static
		+ use<>,
	> {
		arg.options = reference.options().clone();
		let path = format!("/resolve/{}", reference.node());
		self.request_reference(&path, &arg, TANGRAM_CONTENT_TYPE)
			.await
	}
}
