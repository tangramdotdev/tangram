use {
	crate::Component,
	futures::{FutureExt as _, future::BoxFuture},
	std::collections::BTreeMap,
	tangram_client::prelude::*,
	tangram_index::{
		list::{Arg, Node},
		prelude::*,
	},
	tangram_server_core::{
		Session,
		list::{Page, PageArg, Scope, remote::Query},
	},
};

struct Search<'a> {
	arg: &'a PageArg<'a>,
	component: &'a Component,
	items: Vec<tg::list::Item>,
	recursive: bool,
	session: &'a Session,
	subjects: Option<Vec<tg::authorization::Subject>>,
}

impl Component {
	pub(super) async fn list_local_page(
		&self,
		session: &Session,
		arg: &PageArg<'_>,
		versions: &mut BTreeMap<tg::Id, String>,
	) -> tg::Result<Page> {
		// Wait for the writes before resolving even the parent of the query.
		session.wait_for_database_index_writes().await?;
		let index = &session.server.index;
		let (parent, recursive) = match &arg.scope {
			Scope::All => (None, true),
			Scope::Children(None) => (None, false),
			Scope::Children(Some(tg::Selector::Id(id))) => (Some(id.clone()), false),
			Scope::Children(Some(tg::Selector::Specifier(specifier))) => {
				let Some(id) = index.try_get_id_for_specifier(specifier).await? else {
					return Ok(Page {
						items: Vec::new(),
						next: None,
					});
				};
				(Some(id), false)
			},
			Scope::Descendants(id) => (Some(id.clone()), true),
		};

		// Traverse the selected children in specifier order.
		let root = matches!(session.context.principal, tg::Principal::Root);
		let mut search = Search {
			arg,
			component: self,
			items: Vec::new(),
			recursive,
			session,
			subjects: None,
		};
		let parent_key = if recursive
			&& !arg.reverse
			&& arg.after.is_some()
			&& let Some(id) = &parent
		{
			index
				.try_get_specifier_for_id(id)
				.await?
				.map_or_default(|specifier| specifier.key())
		} else {
			Vec::new()
		};
		search.visit(parent, root, parent_key).await?;
		let mut items = search.items;
		let more = items.len() > arg.limit;
		items.truncate(arg.limit);
		let next = more
			.then(|| items.last().map(|item| item.specifier.key()))
			.flatten();

		// Fetch the targets of the selected tags together.
		let ids = items
			.iter()
			.filter(|item| item.kind() == tg::id::Kind::Tag)
			.map(|item| tg::tag::Id::try_from(item.id.clone()))
			.collect::<tg::Result<Vec<_>>>()?;
		if !ids.is_empty() {
			let mut tags = index.try_get_tags(&ids).await?.into_iter();
			items.retain_mut(|item| {
				if item.kind() != tg::id::Kind::Tag {
					return true;
				}
				let Some(tag) = tags.next().flatten() else {
					return false;
				};
				if tag.specifier != item.specifier {
					return false;
				}
				versions.insert(item.id.clone(), tag.version);
				item.target = Some(tag.target);
				true
			});
		}

		Ok(Page { items, next })
	}
}

impl Search<'_> {
	fn visit(
		&mut self,
		parent: Option<tg::Id>,
		inherited: bool,
		parent_key: Vec<u8>,
	) -> BoxFuture<'_, tg::Result<()>> {
		async move {
			// A visible ancestor only reveals the path to a grant. A readable ancestor opens the whole subtree.
			if let Some(parent) = &parent
				&& !matches!(
					parent.kind(),
					tg::id::Kind::Group | tg::id::Kind::Organization | tg::id::Kind::User
				) {
				return Ok(());
			}
			let readable = if !inherited && let Some(parent) = &parent {
				let permission = tangram_server_grant_common::read_permission_for_resource(parent)?;
				let check =
					tangram_server_core::verify::Arg::new(parent.clone()).required(permission);
				self.session.verify(check).await?.outcome
					== tangram_server_core::authorization::Outcome::Satisfied
			} else {
				inherited
			};

			// Intersect the match bounds with the cursor, keeping the subtree containing it.
			let (mut start, mut end) = self
				.arg
				.key_range
				.clone()
				.unwrap_or_else(|| (Vec::new(), vec![0xff]));
			if let Some(after) = &self.arg.after {
				if self.arg.reverse {
					end = end.min(after.clone());
				} else if self.recursive {
					if let Some(child) = tg::Specifier::child_key(&parent_key, after) {
						start = child.to_vec();
					}
				} else {
					start = start.max(successor(after));
				}
			}

			// Merge one bounded range per subject before applying the page limit.
			let mut limit = (self.arg.limit + 1).min(256);
			while start < end {
				let query = Arg {
					end: end.clone(),
					limit,
					parent: parent.clone(),
					reverse: self.arg.reverse,
					start: start.clone(),
					subject: None,
				};
				let nodes = self.children(query, readable).await?;
				let exhausted = nodes.len() < limit;
				let Some(last) = nodes.last() else {
					break;
				};
				if self.arg.reverse {
					end = last.specifier.key();
				} else {
					start = successor(&last.specifier.key());
				}
				let batch: Vec<_> = nodes
					.into_iter()
					.filter_map(|node| {
						let location = tg::Location::Local(tg::location::Local::default());
						let item = tg::list::Item {
							id: node.id.clone(),
							location: Some(location),
							parent: node.parent,
							specifier: node.specifier,
							target: None,
						};
						let include = self.include(&item);
						let descend = self.descend(&item);
						(include || descend).then_some((node.id, (item, include, descend)))
					})
					.collect();

				// Keep authorization checks for inherited permissions and changes during discovery.
				let items = if matches!(self.session.context.principal, tg::Principal::Root) {
					batch.into_iter().map(|(_, item)| item).collect()
				} else {
					self.component
						.filter_visible_items(self.session, batch)
						.await?
				};

				// A parent precedes its descendants in forward order and follows them in reverse.
				for (item, include, descend) in items {
					if self.arg.reverse && descend {
						self.visit(Some(item.id.clone()), readable, Vec::new())
							.await?;
						if self.items.len() > self.arg.limit {
							return Ok(());
						}
					}
					let child = (!self.arg.reverse && descend)
						.then(|| (item.id.clone(), item.specifier.key()));
					if include {
						self.items.push(item);
						if self.items.len() > self.arg.limit {
							return Ok(());
						}
					}
					if let Some((id, key)) = child {
						self.visit(Some(id), readable, key).await?;
						if self.items.len() > self.arg.limit {
							return Ok(());
						}
					}
				}
				if exhausted {
					break;
				}
				limit = (limit * 2).min(256);
			}

			Ok(())
		}
		.boxed()
	}

	async fn children(&mut self, query: Arg, readable: bool) -> tg::Result<Vec<Node>> {
		let index = &self.session.server.index;
		if readable {
			return index.list_children(query).await;
		}

		// Resolve memberships only when a range needs filtering, once for the entire traversal.
		let subjects = if let Some(subjects) = &self.subjects {
			subjects
		} else {
			let subjects = index
				.get_subjects_for_principal(&self.session.context.principal)
				.await?;
			self.subjects.insert(subjects)
		};
		let requests = subjects.iter().map(|subject| {
			let mut query = query.clone();
			query.subject = Some(subject.clone());
			index.list_children(query)
		});
		let pages = futures::future::try_join_all(requests).await?;
		let mut nodes = pages
			.into_iter()
			.flatten()
			.map(|node| (node.specifier.key(), node))
			.collect::<BTreeMap<_, _>>();

		// Users may read themselves without an explicit grant.
		let users = match &self.arg.query {
			Query::List(arg) => arg.users,
			Query::Match(arg) => arg.users,
		};
		if query.parent.is_none()
			&& (self.recursive || users)
			&& let tg::Principal::User(user) = &self.session.context.principal
		{
			let id = tg::Id::from(user.clone());
			if let Some(specifier) = index.try_get_specifier_for_id(&id).await? {
				let key = specifier.key();
				if key >= query.start && key < query.end {
					let node = Node {
						id,
						parent: None,
						specifier,
					};
					nodes.insert(key, node);
				}
			}
		}

		let nodes = nodes.into_values();
		let nodes = if query.reverse {
			nodes.rev().take(query.limit).collect()
		} else {
			nodes.take(query.limit).collect()
		};
		Ok(nodes)
	}

	fn include(&self, item: &tg::list::Item) -> bool {
		(self.arg.filter)(item)
			&& self.arg.after.as_ref().is_none_or(|after| {
				if self.arg.reverse {
					item.specifier.key() < *after
				} else {
					item.specifier.key() > *after
				}
			})
	}

	fn descend(&self, item: &tg::list::Item) -> bool {
		self.recursive
			&& matches!(
				item.kind(),
				tg::id::Kind::Group | tg::id::Kind::Organization | tg::id::Kind::User
			)
			&& self.arg.after.as_ref().is_none_or(|after| {
				let (start, end) = item.specifier.descendants_key_range();
				if self.arg.reverse {
					start < *after
				} else {
					end > *after
				}
			})
	}
}

fn successor(key: &[u8]) -> Vec<u8> {
	let mut key = key.to_vec();
	key.push(0xff);
	key
}
