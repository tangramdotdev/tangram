use {
	crate::prelude::*,
	futures::Stream,
	serde_with::{DisplayFromStr, PickFirst, serde_as},
	std::pin::pin,
	tangram_futures::stream::TryExt as _,
	tangram_util::serde::{is_default, is_false},
};

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
pub struct Arg {
	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub cached: bool,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	pub checkin: tg::checkin::Options,

	#[deser(flatten)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[serde(flatten)]
	pub options: tg::reference::Options,

	#[deser(alias = "ttl", default, skip_serializing_if = is_default)]
	#[serde(alias = "ttl", default, skip_serializing_if = "is_default")]
	pub time_to_live: tg::remote::cache::TimeToLive,
}

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
pub struct Output {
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
		self.request_reference(&path, &arg).await
	}
}
