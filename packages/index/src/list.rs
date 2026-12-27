use {foundationdb_tuple::Subspace, std::collections::BTreeMap, tangram_client::prelude::*};

// Leave space in LMDB keys for the subspace, subject, parent, and node ID.
const PREFIX: usize = 256;

#[derive(Clone, Debug)]
pub struct Arg {
	pub end: Vec<u8>,
	pub limit: usize,
	pub parent: Option<tg::Id>,

	/// Restrict the range to children visible to the principal through grants.
	pub restricted: bool,

	pub reverse: bool,
	pub start: Vec<u8>,
}

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Node {
	#[tangram_serialize(id = 0)]
	pub id: tg::Id,

	#[tangram_serialize(id = 1)]
	pub parent: Option<tg::Id>,

	#[tangram_serialize(id = 2)]
	pub specifier: tg::Specifier,
}

#[derive(Default)]
pub struct Page {
	boundary: Option<Vec<u8>>,
	nodes: BTreeMap<Vec<u8>, Node>,
}

impl Arg {
	// Merge overlapping grants before applying the limit to the combined range.
	#[must_use]
	pub fn merge(&self, mut pages: Vec<Vec<Node>>) -> Vec<Node> {
		if pages.len() == 1 {
			return pages.pop().unwrap();
		}
		let mut nodes = BTreeMap::new();
		for node in pages.into_iter().flatten() {
			nodes.insert(node.specifier.key(), node);
		}
		let nodes = nodes.into_values();
		if self.reverse {
			nodes.rev().take(self.limit).collect()
		} else {
			nodes.take(self.limit).collect()
		}
	}

	#[must_use]
	pub fn range(
		&self,
		subspace: &Subspace,
		subject: Option<&tg::authorization::Subject>,
	) -> (Vec<u8>, Vec<u8>) {
		let mut start = prefix(subspace, self.parent.as_ref(), subject);
		let mut end = start.clone();
		start.extend(self.start.iter().take(PREFIX));
		end.extend(self.end.iter().take(PREFIX));
		if self.end.len() > PREFIX {
			end.push(0xff);
		}
		(start, end)
	}
}

impl Node {
	#[must_use]
	pub fn key(
		&self,
		subspace: &Subspace,
		subject: Option<&tg::authorization::Subject>,
	) -> Vec<u8> {
		let mut key = prefix(subspace, self.parent.as_ref(), subject);
		key.extend(self.specifier.key().into_iter().take(PREFIX));
		key.extend_from_slice(self.id.to_bytes().as_ref());
		key
	}

	pub fn serialize(&self) -> tg::Result<Vec<u8>> {
		tangram_serialize::to_vec(self)
			.map_err(|error| tg::error!(!error, "failed to serialize the node"))
	}
}

impl Page {
	// Finish a truncated prefix before sorting its entries by their full keys.
	pub fn push(&mut self, arg: &Arg, bytes: &[u8]) -> tg::Result<bool> {
		let node: Node = tangram_serialize::from_slice(bytes)
			.map_err(|error| tg::error!(!error, "failed to deserialize the node"))?;
		let key = node.specifier.key();
		if self
			.boundary
			.as_ref()
			.is_some_and(|prefix| !key.starts_with(prefix))
		{
			return Ok(false);
		}
		if key >= arg.start && key < arg.end {
			if self.nodes.len() + 1 == arg.limit {
				self.boundary = key.get(..PREFIX).map(<[u8]>::to_vec);
			}
			self.nodes.insert(key, node);
			if self.nodes.len() > arg.limit {
				if arg.reverse {
					self.nodes.pop_first();
				} else {
					self.nodes.pop_last();
				}
			}
		}
		Ok(self.nodes.len() < arg.limit || self.boundary.is_some())
	}

	#[must_use]
	pub fn finish(self, arg: &Arg) -> Vec<Node> {
		let nodes = self.nodes.into_values();
		if arg.reverse {
			nodes.rev().collect()
		} else {
			nodes.collect()
		}
	}
}

fn prefix(
	subspace: &Subspace,
	parent: Option<&tg::Id>,
	subject: Option<&tg::authorization::Subject>,
) -> Vec<u8> {
	let subject = subject.map_or_default(ToString::to_string);
	let parent = parent.map_or_default(tg::Id::to_bytes);
	subspace.pack(&("children", subject, parent.as_ref()))
}
