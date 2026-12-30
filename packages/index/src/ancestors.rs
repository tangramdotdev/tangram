use {
	crate::{
		process::object::Kind as Field,
		verify::facts::{Output, Request},
	},
	foundationdb_tuple::Subspace,
	std::collections::HashSet,
	tangram_client::{id::Kind, prelude::*},
};

#[cfg(test)]
mod tests;

/// Bound the work in a single read transaction even when no path matches.
pub const STEPS_PER_READ: usize = 32;

/// The reverse edge prefixes in the index backend's subspace.
pub struct Keys<'a> {
	pub child_object: i32,
	pub child_process: i32,
	pub object_process: i32,
	pub subspace: &'a Subspace,
	pub target_tag: i32,
}

/// A depth-first walk of simple paths with a shared visit limit across index transactions.
#[derive(Clone, Default)]
pub struct Paths {
	after: Option<tg::Id>,
	branch: Vec<Frame>,
	dead_ends: HashSet<tg::Id, tg::id::BuildHasher>,
	max_depth: Option<usize>,
	path: Option<Vec<tg::Id>>,
	pending: Option<tg::process::Id>,
	remaining: usize,
	seen: HashSet<tg::Id, tg::id::BuildHasher>,
	until: Option<Kind>,
	until_remote: Option<String>,
}

#[derive(Clone)]
struct Frame {
	/// The walk started at the first parent and has found no matches, cycles, or depth cutoffs.
	empty: bool,

	id: tg::Id,
}

/// Check a caller-supplied cursor in one batch before following its outermost ancestor.
pub async fn contains_path(
	index: &impl crate::Index,
	id: &tg::Id,
	path: &[tg::Id],
) -> tg::Result<bool> {
	let edges = path.iter().zip(path.iter().skip(1).chain([id]));
	let mut requests = Vec::new();
	for (parent, child) in edges.clone() {
		let request = match (parent.kind(), child.kind()) {
			(Kind::Tag, kind) if kind.is_object() || kind == Kind::Process => Request::Tag {
				tag: parent.clone().try_into()?,
			},
			(Kind::Process, kind) if kind.is_object() => Request::ProcessObject {
				object: child.clone().try_into()?,
				process: parent.clone().try_into()?,
			},
			(a, b) if a.is_object() && b.is_object() => Request::ObjectChild {
				child: child.clone().try_into()?,
				parent: parent.clone().try_into()?,
			},
			(_, Kind::Group) => Request::Group {
				group: child.clone().try_into()?,
			},
			(_, Kind::Process) => {
				let process = tg::process::Id::try_from(child.clone())?;
				if parent.kind() == Kind::Process {
					requests.push(Request::ProcessChild {
						child: process.clone(),
						parent: parent.clone().try_into()?,
					});
				}
				Request::Process { process }
			},
			(_, Kind::Sandbox) => Request::SandboxPrincipals {
				sandbox: child.clone().try_into()?,
			},
			(_, Kind::Secret) => Request::Secret {
				secret: child.clone().try_into()?,
			},
			(_, Kind::Tag) => Request::Tag {
				tag: child.clone().try_into()?,
			},
			_ => return Ok(false),
		};
		requests.push(request);
	}

	let mut facts = index.read_verification_facts(requests).await?.into_iter();
	for (parent, child) in edges {
		let linked = child.kind() == Kind::Process
			&& parent.kind() == Kind::Process
			&& matches!(facts.next(), Some(Output::Bool(true)));
		let fact = facts
			.next()
			.ok_or_else(|| tg::error!("missing an ancestor fact"))?;
		let matches = match fact {
			Output::Bool(value) => value,
			Output::Group(Some(group)) => group.parent.as_ref() == Some(parent),
			Output::Process(Some(process)) => {
				process.creator.to_id().as_ref() == Some(parent)
					|| process.owner.to_id().as_ref() == Some(parent)
			},
			Output::ProcessObjectKinds(kinds) => !kinds.is_empty(),
			Output::SandboxPrincipals(Some((creator, owner))) => {
				creator.to_id().as_ref() == Some(parent) || owner.to_id().as_ref() == Some(parent)
			},
			Output::Secret(Some(secret)) => secret.parent.as_ref() == Some(parent),
			Output::Tag(Some(tag)) if child.kind() == Kind::Tag => {
				tag.parent.as_ref() == Some(parent)
			},
			Output::Tag(Some(tag)) => match tag.target {
				tg::Either::Left(object) => tg::Id::from(object) == *child,
				tg::Either::Right(process) => tg::Id::from(process) == *child,
			},
			_ => false,
		};
		if !linked && !matches {
			return Ok(false);
		}
	}

	Ok(true)
}

impl Keys<'_> {
	fn edge(&self, kind: i32, child: &tg::Id, parent: &tg::Id) -> Vec<u8> {
		self.subspace
			.pack(&(kind, child.to_bytes().as_ref(), parent.to_bytes().as_ref()))
	}
}

impl Paths {
	pub fn new(
		id: &tg::Id,
		after: &[tg::Id],
		until: Option<Kind>,
		until_remote: Option<String>,
		max_visits: usize,
	) -> tg::Result<Self> {
		if until_remote.is_some() && until != Some(Kind::Process) {
			return Err(tg::error!(
				argument,
				"expected until to be process when filtering by remote"
			));
		}
		if max_visits == 0 {
			return Err(tg::error!(
				argument,
				"expected a positive ancestor visit limit"
			));
		}

		// A cursor can resume partway through each of its ancestors, so none can be marked as a dead end.
		let branch = std::iter::once(id)
			.chain(after.iter().rev())
			.map(|id| Frame {
				empty: false,
				id: id.clone(),
			})
			.collect::<Vec<_>>();
		let seen = branch
			.iter()
			.map(|frame| frame.id.clone())
			.collect::<HashSet<_, tg::id::BuildHasher>>();
		if seen.len() != branch.len() || after.iter().skip(1).any(|id| Some(id.kind()) == until) {
			return Err(tg::error!(argument, "invalid ancestor path"));
		}
		let mut traversal = Self {
			branch,
			remaining: max_visits,
			seen,
			until,
			until_remote,
			..Self::default()
		};
		if after.first().is_some_and(|id| Some(id.kind()) == until) {
			traversal.backtrack();
		}

		Ok(traversal)
	}

	#[must_use]
	pub fn max_depth(mut self, limit: usize) -> Self {
		self.max_depth = Some(limit);
		self
	}

	/// Run bounded reads until the next path is ready, releasing the transaction between calls.
	pub async fn try_next(&mut self, index: &impl crate::Index) -> tg::Result<Option<Vec<tg::Id>>> {
		while self.remaining > 0 && !self.branch.is_empty() {
			*self = index.advance_ancestor_paths(std::mem::take(self)).await?;
			if let Some(path) = self.path.take() {
				return Ok(Some(path));
			}
		}
		Ok(None)
	}

	/// Return the path at the visit limit, even if it did not match the requested kind.
	#[must_use]
	pub fn into_cursor(self) -> Option<Vec<tg::Id>> {
		if self.remaining > 0 {
			return None;
		}

		// A terminal or previously exhausted parent has already been popped from the branch.
		let branch = self.branch.into_iter().skip(1).rev().map(|frame| frame.id);
		let path = self.after.into_iter().chain(branch).collect();

		Some(path)
	}

	/// Seek directly to the next parent in each applicable index.
	pub fn requests(&self, keys: &Keys<'_>) -> tg::Result<Option<Vec<Request>>> {
		if self.remaining == 0 || self.path.is_some() {
			return Ok(None);
		}
		if let Some(process) = &self.pending {
			return Ok(Some(vec![Request::Process {
				process: process.clone(),
			}]));
		}
		let Some(Frame { id, .. }) = self.branch.last() else {
			return Ok(None);
		};
		if self
			.max_depth
			.is_some_and(|limit| self.branch.len() > limit)
		{
			return Ok(Some(Vec::new()));
		}
		let after = self.after.as_ref();
		let mut requests = Vec::new();
		match id.kind() {
			Kind::Group => requests.push(Request::Group {
				group: id.clone().try_into()?,
			}),
			Kind::Process => {
				let process = tg::process::Id::try_from(id.clone())?;
				let after = after
					.filter(|id| id.kind() == Kind::Process)
					.map(|parent| keys.edge(keys.child_process, id, parent));
				requests.push(Request::ProcessParents {
					after,
					limit: 1,
					process: process.clone(),
				});
				requests.push(Request::Process { process });
			},
			Kind::Sandbox => requests.push(Request::SandboxPrincipals {
				sandbox: id.clone().try_into()?,
			}),
			Kind::Secret => requests.push(Request::Secret {
				secret: id.clone().try_into()?,
			}),
			Kind::Tag => requests.push(Request::Tag {
				tag: id.clone().try_into()?,
			}),
			kind if kind.is_object() => {
				let object = tg::object::Id::try_from(id.clone())?;
				let cursor = after
					.filter(|id| id.kind().is_object())
					.map(|parent| keys.edge(keys.child_object, id, parent));
				requests.push(Request::ObjectParents {
					after: cursor,
					limit: 1,
					object: object.clone(),
				});

				// Merge the four process fields by ID so a process referencing an object twice has just one path.
				if after.is_none_or(|id| id.kind() == Kind::Process) {
					let bytes = id.to_bytes();
					for field in [Field::Command, Field::Error, Field::Log, Field::Output] {
						let cursor = match after {
							Some(process) => keys.subspace.pack(&(
								keys.object_process,
								bytes.as_ref(),
								field,
								process.to_bytes().as_ref(),
							)),
							None => {
								keys.subspace
									.pack(&(keys.object_process, bytes.as_ref(), field))
							},
						};
						requests.push(Request::ObjectProcesses {
							after: Some(cursor),
							limit: 1,
							object: object.clone(),
						});
					}
				}
			},
			_ => (),
		}

		// A tag's named ancestors cannot lead back to a process.
		if (id.kind().is_object() || id.kind() == Kind::Process)
			&& self.until != Some(Kind::Process)
		{
			let after = after.filter(|id| id.kind() == Kind::Tag).map(|tag| {
				keys.subspace
					.pack(&(keys.target_tag, id.to_bytes().as_ref(), tag.to_string()))
			});
			requests.push(Request::TargetTags {
				after,
				limit: 1,
				target: id.clone(),
			});
		}

		Ok(Some(requests))
	}

	/// Visit the next parent or backtrack, copying a path only when it matches.
	pub fn advance(&mut self, facts: Vec<Output>) -> tg::Result<()> {
		// Check the terminal process in the same read batch before copying a path.
		if let Some(process) = self.pending.take() {
			let [Output::Process(record)] = facts.as_slice() else {
				return Err(tg::error!("expected a process fact"));
			};
			let location = record.as_ref().and_then(|record| record.location.as_ref());
			let parent = tg::Id::from(process);
			if matches!(location, Some(tg::Location::Remote(origin)) if Some(&origin.name) == self.until_remote.as_ref())
			{
				self.visit(parent);
			} else {
				self.remaining -= 1;
				self.dead_ends.insert(parent.clone());
				self.after = Some(parent);
			}
			return Ok(());
		}

		let mut parents = Vec::new();
		for fact in facts {
			match fact {
				Output::Group(group) => parents.extend(group.and_then(|group| group.parent)),
				Output::Ids { ids, .. } => parents.extend(ids),
				Output::ObjectProcesses { processes, .. } => parents.extend(
					processes
						.into_iter()
						.map(|(process, _)| tg::Id::from(process)),
				),
				Output::Process(process) => {
					if let Some(process) = process {
						parents.extend(process.creator.to_id());
						parents.extend(process.owner.to_id());
					}
				},
				Output::SandboxPrincipals(principals) => {
					if let Some((creator, owner)) = principals {
						parents.extend(creator.to_id());
						parents.extend(owner.to_id());
					}
				},
				Output::Secret(secret) => parents.extend(secret.and_then(|secret| secret.parent)),
				Output::Tag(tag) => parents.extend(tag.and_then(|tag| tag.parent)),
				Output::Tags { tags, .. } => parents.extend(tags.into_iter().map(tg::Id::from)),
				_ => return Err(tg::error!("unexpected ancestor fact")),
			}
		}

		// Visit processes before other parents, using the packed ID order within each relation.
		fn order(id: &tg::Id) -> (bool, &tg::Id) {
			(id.kind() != Kind::Process, id)
		}
		let parent = parents
			.into_iter()
			.filter(|parent| {
				self.after
					.as_ref()
					.is_none_or(|after| order(parent) > order(after))
			})
			.min_by(|a, b| order(a).cmp(&order(b)));
		let Some(parent) = parent else {
			self.backtrack();
			return Ok(());
		};

		// A cycle only rules out this path. Another path to the same node may succeed.
		if self.seen.contains(&parent) {
			self.branch.last_mut().unwrap().empty = false;
			self.after = Some(parent);
			return Ok(());
		}

		// Defer the visit until the process location is known, even on the last visit of the page.
		if self.dead_ends.contains(&parent) {
			self.remaining -= 1;
			self.after = Some(parent);
		} else if self.until_remote.is_some() && parent.kind() == Kind::Process {
			self.pending = Some(parent.try_into()?);
		} else {
			self.visit(parent);
		}

		Ok(())
	}

	fn visit(&mut self, parent: tg::Id) {
		// Stop on a descent so the path alone is sufficient to resume the next page.
		self.remaining -= 1;
		let stop = Some(parent.kind()) == self.until;
		let matched = stop || self.until.is_none();
		let empty = !matched && self.max_depth.is_none_or(|limit| self.branch.len() < limit);
		self.after = None;
		self.seen.insert(parent.clone());
		let frame = Frame { empty, id: parent };
		self.branch.push(frame);
		if matched {
			let path = self
				.branch
				.iter()
				.skip(1)
				.rev()
				.map(|frame| frame.id.clone())
				.collect();
			self.path = Some(path);
		}
		if stop {
			self.backtrack();
		}
	}

	fn backtrack(&mut self) {
		let frame = self.branch.pop().unwrap();
		self.seen.remove(&frame.id);

		// Reuse only complete negative results. A matching branch must still yield every distinct path.
		if frame.empty {
			self.dead_ends.insert(frame.id.clone());
		} else if let Some(parent) = self.branch.last_mut() {
			parent.empty = false;
		}
		self.after = Some(frame.id);
	}
}
