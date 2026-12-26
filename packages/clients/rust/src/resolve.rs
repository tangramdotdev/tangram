use {
	crate::prelude::*,
	futures::Stream,
	serde_with::{DisplayFromStr, PickFirst, serde_as},
	std::{path::PathBuf, pin::pin},
	tangram_futures::stream::TryExt as _,
	tangram_util::serde::{is_default, is_false},
};

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Arg {
	/// The path from the root to the starting object, excluding that object.
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	pub ancestors: Vec<tg::Id>,

	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[serde(default, skip_serializing_if = "is_false")]
	pub cached: bool,

	#[serde_as(deserialize_as = "crate::checkin::OptionsArg")]
	#[serde(default, skip_serializing_if = "is_default")]
	pub checkin: tg::checkin::Options,

	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[serde(default, skip_serializing_if = "is_false")]
	pub follow: bool,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub get: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub id: Option<tg::object::Id>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::location::Arg>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub name: Option<String>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub source: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub store: Option<tg::artifact::Id>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub tag: Option<tg::Specifier>,

	#[serde(alias = "ttl", default, skip_serializing_if = "is_default")]
	pub time_to_live: tg::remote::cache::TimeToLive,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct Output {
	pub referent: tg::Referent,
}

impl Arg {
	#[must_use]
	pub fn with_reference_options(options: tg::reference::Options) -> Self {
		Self {
			ancestors: options.ancestors,
			follow: options.follow,
			get: options.get,
			id: options.id,
			location: options.location,
			name: options.name,
			path: options.path,
			source: options.source,
			store: options.store,
			tag: options.tag,
			..Self::default()
		}
	}

	#[must_use]
	pub fn reference_options(&self) -> tg::reference::Options {
		tg::reference::Options {
			ancestors: self.ancestors.clone(),
			follow: self.follow,
			get: self.get.clone(),
			id: self.id.clone(),
			location: self.location.clone(),
			name: self.name.clone(),
			path: self.path.clone(),
			source: self.source.clone(),
			store: self.store.clone(),
			tag: self.tag.clone(),
		}
	}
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
		arg: tg::resolve::Arg,
	) -> tg::Result<
		impl Stream<Item = tg::Result<tg::progress::Event<Option<tg::resolve::Output>>>>
		+ Send
		+ 'static
		+ use<>,
	> {
		let arg = Arg {
			cached: arg.cached,
			checkin: arg.checkin,
			time_to_live: arg.time_to_live,
			..Arg::with_reference_options(reference.options().clone())
		};
		let path = format!("/resolve/{}", reference.node());
		self.request_reference(&path, &arg).await
	}
}
