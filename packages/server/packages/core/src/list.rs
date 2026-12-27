use {
	crate::Session, futures::future::BoxFuture, tangram_client::prelude::*,
	tangram_http::body::Boxed as BoxBody,
};

pub mod remote;

/// The cursor of the list and match endpoints, which continues after the key of the last item.
#[derive(deser::Deserialize, deser::Serialize)]
#[deser(tag = "version")]
pub enum Cursor {
	V0 { after: Vec<u8> },
}

pub struct Kinds {
	pub groups: bool,
	pub organizations: bool,
	pub secrets: bool,
	pub tags: bool,
	pub users: bool,
}

pub struct PageArg<'a> {
	/// The key to continue after.
	pub after: Option<Vec<u8>>,

	pub cached: bool,

	/// The inclusive lower and exclusive upper bounds of a match.
	pub key_range: Option<(Vec<u8>, Vec<u8>)>,

	pub kinds: Kinds,

	pub limit: usize,

	pub location: Option<&'a tg::location::Arg>,

	/// The query to send to each remote, whose cursor and limit are set for each page.
	pub query: self::remote::Query,

	pub reverse: bool,

	pub scope: Scope,

	pub time_to_live: tg::remote::cache::TimeToLive,
}

/// The specifiers that a page of local items is listed from.
#[derive(Clone)]
pub enum Scope {
	/// Every specifier.
	All,

	/// The children of a parent, or the root specifiers when there is no parent.
	Children(Option<tg::Selector<tg::Id>>),

	/// The descendants of a node.
	Descendants(tg::Id),
}

pub struct Page {
	pub items: Vec<tg::list::Item>,

	/// The key to continue after, when there are more items.
	pub next: Option<Vec<u8>>,
}

/// The list component.
pub trait Component: crate::Component {
	fn list_page<'a>(
		&'a self,
		session: &'a Session,
		arg: PageArg<'a>,
	) -> BoxFuture<'a, tg::Result<Page>>;

	fn list<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::list::Arg,
	) -> BoxFuture<'a, tg::Result<tg::list::Output>>;

	fn request<'a>(
		&'a self,
		session: &'a Session,
		request: http::Request<BoxBody>,
	) -> BoxFuture<'a, tg::Result<http::Response<BoxBody>>>;

	fn list_local_items<'a>(
		&'a self,
		session: &'a Session,
	) -> BoxFuture<'a, tg::Result<Vec<tg::list::Item>>>;
}

impl Kinds {
	#[must_use]
	pub fn includes(&self, item: &tg::list::Item) -> bool {
		match item.kind() {
			tg::id::Kind::Group => self.groups,
			tg::id::Kind::Organization => self.organizations,
			tg::id::Kind::Secret => self.secrets,
			tg::id::Kind::Tag => self.tags,
			tg::id::Kind::User => self.users,
			_ => false,
		}
	}
}
