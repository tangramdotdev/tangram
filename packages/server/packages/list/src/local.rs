use {
	crate::Component,
	std::collections::{BTreeMap, VecDeque},
	tangram_client::prelude::*,
	tangram_index::{
		list::{Arg, Node},
		prelude::*,
	},
	tangram_server_core::{
		Session,
		list::{Page, PageArg, Scope},
	},
};

// Bound both the number of concurrent ranges and the number of candidates in a batch.
const MAX_RANGES: usize = 32;
const MAX_NODES: usize = 256;

struct Search<'a> {
	arg: &'a PageArg<'a>,
	component: &'a Component,

	recursive: bool,
	session: &'a Session,
}

enum Step {
	Emit(tg::list::Item),
	Read(Arg),
}

struct Candidate {
	descend: bool,
	include: bool,
	item: tg::list::Item,
	position: usize,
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
		let search = Search {
			arg,
			component: self,
			recursive,
			session,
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
		let readable = if !root && let Some(id) = &parent {
			if !container(id) {
				return Ok(Page {
					items: Vec::new(),
					next: None,
				});
			}
			let permission = tangram_server_grant_common::read_permission_for_resource(id)?;
			let check = tangram_server_core::verify::Arg::new(id.clone()).required(permission);
			session.verify(check).await?.outcome
				== tangram_server_core::authorization::Outcome::Satisfied
		} else {
			root
		};
		let query = search.range(parent, readable, &parent_key);
		let mut items = search.run(query).await?;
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
	async fn run(&self, query: Arg) -> tg::Result<Vec<tg::list::Item>> {
		if query.start >= query.end {
			return Ok(Vec::new());
		}
		let mut items = Vec::new();
		let mut pending = VecDeque::from([Step::Read(query)]);
		while let Some(step) = pending.pop_front() {
			match step {
				Step::Emit(item) => {
					items.push(item);
					if items.len() > self.arg.limit {
						break;
					}
				},
				Step::Read(query) => {
					// Read ahead only as far as the next page boundary.
					let mut queries = vec![query];
					let mut emitted = Vec::new();
					let remaining = self.arg.limit + 1 - items.len();
					while queries.len() < MAX_RANGES.min(remaining) && emitted.len() < remaining {
						match pending.pop_front() {
							Some(Step::Read(query)) => queries.push(query),
							Some(Step::Emit(item)) => emitted.push((queries.len() - 1, item)),
							None => break,
						}
					}
					let mut pages = self.batch(queries).await?;
					for (position, item) in emitted {
						pages[position].push(Step::Emit(item));
					}

					// Resume depth-first order, including each range's continuation before the next sibling.
					for step in pages.into_iter().flatten().rev() {
						pending.push_front(step);
					}
				},
			}
		}
		Ok(items)
	}

	async fn batch(&self, mut queries: Vec<Arg>) -> tg::Result<Vec<Vec<Step>>> {
		// Divide the candidate budget across the sibling ranges.
		let limit = MAX_NODES / queries.len();
		for query in &mut queries {
			query.limit = query.limit.min(limit);
		}
		let index = &self.session.server.index;
		let principal = &self.session.context.principal;

		// Look up the caller alongside the root ranges, including a continuation after a nested page.
		let user = async {
			if let Some(position) = queries.iter().position(|query| query.parent.is_none())
				&& (self.recursive || self.arg.kinds.users)
				&& let tg::Principal::User(user) = principal
			{
				let id = tg::Id::from(user.clone());
				if let Some(specifier) = index.try_get_specifier_for_id(&id).await? {
					let node = Node {
						id,
						parent: None,
						specifier,
					};
					return Ok(Some((position, node)));
				}
			}
			Ok(None)
		};
		let (mut pages, user) =
			futures::try_join!(index.list_children(queries.clone(), principal), user)?;

		// Users may read themselves without an explicit grant.
		if let Some((position, user)) = user {
			let query = &queries[position];
			let key = user.specifier.key();
			if key >= query.start && key < query.end {
				let nodes = std::mem::take(&mut pages[position]);
				pages[position] = query.merge(vec![nodes, vec![user]]);
			}
		}

		// Authorize the candidates together, preserving their positions in the traversal.
		let mut candidates = Vec::new();
		let mut continuations = Vec::new();
		let mut steps: Vec<Vec<Step>> = (0..queries.len()).map(|_| Vec::new()).collect();
		for (position, (mut query, nodes)) in queries.into_iter().zip(pages).enumerate() {
			let visible = query.restricted.then_some(true);
			if nodes.len() == query.limit {
				let key = nodes.last().unwrap().specifier.key();
				if query.reverse {
					query.end = key;
				} else {
					query.start = successor(&key);
				}
				query.limit = (query.limit * 2).min(MAX_NODES);
				if query.start < query.end {
					continuations.push((position, query));
				}
			}
			for node in nodes {
				let item = tg::list::Item {
					id: node.id.clone(),
					location: Some(tg::Location::Local(tg::location::Local {
						region: self.session.server.config.region.clone(),
					})),
					parent: node.parent,
					specifier: node.specifier,
					target: None,
				};
				let include = self.include(&item);
				let descend = self.descend(&item);
				if include || descend {
					let candidate = Candidate {
						descend,
						include,
						item,
						position,
					};
					candidates.push((node.id, candidate, visible));
				}
			}
		}
		let items = self
			.component
			.filter_visible_items(self.session, candidates)
			.await?;

		// A parent precedes its descendants in forward order and follows them in reverse.
		for (candidate, readable) in items {
			let Candidate {
				descend,
				include,
				item,
				position,
			} = candidate;
			let page = &mut steps[position];
			let child = descend.then(|| {
				let key = if self.arg.after.is_some() && !self.arg.reverse {
					item.specifier.key()
				} else {
					Vec::new()
				};
				let query = self.range(Some(item.id.clone()), readable, &key);
				Step::Read(query)
			});
			let parent = include.then_some(Step::Emit(item));
			if self.arg.reverse {
				page.extend(child);
				page.extend(parent);
			} else {
				page.extend(parent);
				page.extend(child);
			}
		}
		for (position, query) in continuations {
			steps[position].push(Step::Read(query));
		}
		Ok(steps)
	}

	fn range(&self, parent: Option<tg::Id>, readable: bool, parent_key: &[u8]) -> Arg {
		let (mut start, mut end) = self
			.arg
			.key_range
			.clone()
			.unwrap_or_else(|| (Vec::new(), vec![0xff]));
		if let Some(after) = &self.arg.after {
			if self.arg.reverse {
				end = end.min(after.clone());
			} else if self.recursive {
				if let Some(child) = tg::Specifier::child_key(parent_key, after) {
					start = child.to_vec();
				}
			} else {
				start = start.max(successor(after));
			}
		}
		Arg {
			end,
			limit: (self.arg.limit + 1).min(MAX_NODES),
			parent,
			restricted: !readable,
			reverse: self.arg.reverse,
			start,
		}
	}

	fn include(&self, item: &tg::list::Item) -> bool {
		self.arg.kinds.includes(item)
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
			&& container(&item.id)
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

fn container(id: &tg::Id) -> bool {
	matches!(
		id.kind(),
		tg::id::Kind::Group | tg::id::Kind::Organization | tg::id::Kind::User
	)
}

fn successor(key: &[u8]) -> Vec<u8> {
	let mut key = key.to_vec();
	key.push(0xff);
	key
}
