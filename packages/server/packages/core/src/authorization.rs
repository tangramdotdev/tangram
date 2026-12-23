use {crate::Session, futures::future::BoxFuture, tangram_client::prelude::*};

pub use tangram_index::verify::Outcome;

pub mod cache;

/// The authorization component.
pub trait Component: crate::Component {
	fn create_captures<'a>(
		&'a self,
		session: &'a Session,
		resource: tg::Id,
		version: Option<String>,
		roots: Vec<tg::node::Arg>,
		principal: tg::Principal,
		created_at: i64,
	) -> BoxFuture<'a, tg::Result<tangram_index::capture::Captures>>;

	fn create_captures_with_permissions(
		&self,
		session: &Session,
		resource: tg::Id,
		version: Option<String>,
		roots: Vec<(tg::node::Arg, tg::authorization::permission::Set)>,
		principal: tg::Principal,
		created_at: i64,
	) -> tg::Result<tangram_index::capture::Captures>;

	fn authorize_owner<'a>(
		&'a self,
		session: &'a Session,
		owner: Option<&'a tg::Principal>,
	) -> BoxFuture<'a, tg::Result<()>>;

	fn update_process_child_location<'a>(
		&'a self,
		child: &'a mut tg::process::data::Child,
		location: &'a tg::Location,
	);

	fn update_process_children_locations<'a>(
		&'a self,
		data: &'a mut tg::process::Data,
		location: &'a tg::Location,
	);
}

pub trait IntoResource {
	fn into_resource(self) -> tg::node::Arg<tg::Selector<tg::Id>>;
}

impl IntoResource for tg::Id {
	fn into_resource(self) -> tg::node::Arg<tg::Selector<tg::Id>> {
		tg::node::Arg::with_node(tg::Selector::Id(self))
	}
}

impl IntoResource for tg::object::Id {
	fn into_resource(self) -> tg::node::Arg<tg::Selector<tg::Id>> {
		tg::node::Arg::with_node(tg::Selector::Id(self.into()))
	}
}

impl IntoResource for tg::process::Id {
	fn into_resource(self) -> tg::node::Arg<tg::Selector<tg::Id>> {
		tg::node::Arg::with_node(tg::Selector::Id(self.into()))
	}
}

impl IntoResource for tg::sandbox::Id {
	fn into_resource(self) -> tg::node::Arg<tg::Selector<tg::Id>> {
		tg::node::Arg::with_node(tg::Selector::Id(self.into()))
	}
}

impl IntoResource for tg::artifact::Id {
	fn into_resource(self) -> tg::node::Arg<tg::Selector<tg::Id>> {
		tg::node::Arg::with_node(tg::Selector::Id(tg::object::Id::from(self).into()))
	}
}

impl<I> IntoResource for tg::Selector<I>
where
	I: Into<tg::Id>,
{
	fn into_resource(self) -> tg::node::Arg<tg::Selector<tg::Id>> {
		let node = match self {
			tg::Selector::Id(id) => tg::Selector::Id(id.into()),
			tg::Selector::Specifier(specifier) => tg::Selector::Specifier(specifier),
		};
		tg::node::Arg::with_node(node)
	}
}

impl<T: IntoResource> IntoResource for tg::node::Arg<T> {
	fn into_resource(self) -> tg::node::Arg<tg::Selector<tg::Id>> {
		self.map(|node| node.into_resource().node)
	}
}
