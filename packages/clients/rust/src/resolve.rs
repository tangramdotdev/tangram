use {
	crate::prelude::*,
	futures::Stream,
	serde_with::{DisplayFromStr, PickFirst, serde_as},
	std::pin::pin,
	tangram_futures::stream::TryExt as _,
	tangram_util::serde::{is_default, is_false},
};

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
pub struct Arg {
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[serde(default, skip_serializing_if = "is_false")]
	pub cached: bool,

	#[serde(default, skip_serializing_if = "is_default")]
	pub checkin: tg::checkin::Options,

	#[serde(default, skip_serializing_if = "is_default")]
	#[serde(flatten)]
	pub options: tg::reference::Options,

	#[serde(alias = "ttl", default, skip_serializing_if = "is_default")]
	pub time_to_live: tg::remote::cache::TimeToLive,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct Output {
	pub referent: tg::Referent<tg::resolve::Edge>,
}

#[derive(
	Clone,
	Debug,
	derive_more::Display,
	derive_more::TryUnwrap,
	derive_more::Unwrap,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(untagged)]
#[try_unwrap(ref)]
#[unwrap(ref)]
pub enum Edge {
	#[display("{_0}")]
	#[tangram_serialize(id = 0)]
	Id(tg::Id),
	#[display("{_0}")]
	#[tangram_serialize(id = 1)]
	Pointer(tg::graph::data::Pointer),
}

impl Edge {
	pub fn to_graph_edge(self) -> tg::Result<tg::graph::Edge<tg::Object>> {
		match self {
			tg::resolve::Edge::Id(id) => {
				Ok(tg::graph::Edge::Object(tg::Object::with_id(id.try_into()?)))
			},
			tg::resolve::Edge::Pointer(pointer) => {
				Ok(tg::graph::Edge::Pointer(tg::graph::Pointer {
					graph: tg::Graph::with_id(pointer.graph),
					index: pointer.index,
					kind: pointer.kind,
				}))
			},
		}
	}
}

impl tg::Referent<Edge> {
	pub fn into_graph_edge(self) -> tg::Result<tg::Referent<tg::graph::Edge<tg::Object>>> {
		let referent = self.try_map(Edge::to_graph_edge)?;
		if matches!(referent.node, tg::graph::Edge::Index(_)) {
			return Err(tg::error!("missing graph"));
		}
		Ok(referent)
	}
}

impl tg::Reference {
	pub async fn resolve(&self) -> tg::Result<tg::Referent<tg::resolve::Edge>> {
		let instance = tg::instance()?;
		self.resolve_with_instance(instance).await
	}

	pub async fn resolve_with_instance<I>(
		&self,
		instance: &I,
	) -> tg::Result<tg::Referent<tg::resolve::Edge>>
	where
		I: tg::Instance,
	{
		self.try_resolve_with_instance(instance)
			.await?
			.ok_or_else(|| tg::error!("failed to resolve the reference"))
	}

	pub async fn try_resolve(&self) -> tg::Result<Option<tg::Referent<tg::resolve::Edge>>> {
		let instance = tg::instance()?;
		self.try_resolve_with_instance(instance).await
	}

	pub async fn try_resolve_with_instance<I>(
		&self,
		instance: &I,
	) -> tg::Result<Option<tg::Referent<tg::resolve::Edge>>>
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
