use {
	super::Graph,
	num::ToPrimitive as _,
	std::collections::{BTreeMap, HashMap, HashSet},
	tangram_client::prelude::*,
};

/// The state of the checkouts that the sync writes.
#[derive(Default)]
pub(super) struct State {
	checkouts: BTreeMap<tg::artifact::Id, Checkout>,
	contained_blobs: HashSet<tg::blob::Id, tg::id::BuildHasher>,
	files: BTreeMap<tg::blob::Id, Vec<CheckoutFile>>,
	graph_offsets: HashMap<tg::graph::Id, (tg::graph::Id, usize), tg::id::BuildHasher>,
	graph_roots: HashSet<tg::graph::Id, tg::id::BuildHasher>,
	objects: BTreeMap<tg::object::Id, tg::artifact::Id>,
	pub(super) pointers: bool,
	queued_objects: HashSet<tg::object::Id, tg::id::BuildHasher>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Checkout {
	pub dependencies: Vec<tg::Id>,
	pub pointer: Option<tg::graph::data::Pointer>,
	pub put: [u8; 16],
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CheckoutFile {
	pub dependencies: Vec<tg::Id>,
	pub executable: bool,
	pub id: tg::file::Id,
	pub pointer: Option<tg::graph::data::Pointer>,
}

impl Graph {
	#[must_use]
	pub fn checkout_pointers(&self) -> bool {
		self.checkout.pointers
	}

	#[must_use]
	pub fn checkout_files(&self) -> &BTreeMap<tg::blob::Id, Vec<CheckoutFile>> {
		&self.checkout.files
	}

	#[must_use]
	pub fn checkouts(&self) -> &BTreeMap<tg::artifact::Id, Checkout> {
		&self.checkout.checkouts
	}

	pub fn insert_checkout(&mut self, artifact: tg::artifact::Id, checkout: Checkout) {
		self.checkout
			.checkouts
			.entry(artifact)
			.and_modify(|existing| existing.put = existing.put.max(checkout.put))
			.or_insert(checkout);
	}

	#[must_use]
	pub fn checkout_object(&self, object: &tg::object::Id) -> Option<&tg::artifact::Id> {
		self.checkout.objects.get(object)
	}

	pub fn insert_checkout_object(&mut self, object: tg::object::Id, artifact: tg::artifact::Id) {
		self.checkout.objects.insert(object, artifact);
	}

	pub fn finish_checkout(&mut self) {
		self.checkout.contained_blobs = HashSet::default();
	}

	pub fn finish_checkout_input(&mut self) -> BTreeMap<tg::blob::Id, Vec<CheckoutFile>> {
		self.checkout.queued_objects = HashSet::default();
		std::mem::take(&mut self.checkout.files)
	}

	pub fn queue_checkout_object(&mut self, id: &tg::object::Id) -> bool {
		self.checkout.queued_objects.insert(id.clone())
	}

	pub fn unqueue_checkout_object(&mut self, id: &tg::object::Id) {
		self.checkout.queued_objects.remove(id);
	}

	#[must_use]
	pub fn checkout_blob_contained(&self, id: &tg::blob::Id) -> bool {
		self.checkout.contained_blobs.contains(id)
	}

	pub fn update_checkout_object(
		&mut self,
		id: &tg::object::Id,
		data: &tg::object::Data,
	) -> tg::Result<()> {
		if !self.checkout.pointers {
			return Ok(());
		}
		match data {
			tg::object::Data::Blob(tg::blob::Data::Branch(branch)) => {
				self.checkout
					.contained_blobs
					.extend(branch.children.iter().map(|child| child.blob.clone()));
			},
			tg::object::Data::File(tg::file::Data::Node(file)) => {
				let Some(contents) = &file.contents else {
					return Ok(());
				};
				let Ok(id) = tg::file::Id::try_from(id.clone()) else {
					return Ok(());
				};
				let dependencies = Self::checkout_file_dependencies(file, None);
				self.insert_checkout_file(
					contents.clone(),
					dependencies,
					id,
					file.executable,
					None,
				);
			},
			tg::object::Data::Graph(graph) => {
				let Ok(graph_id) = tg::graph::Id::try_from(id.clone()) else {
					return Ok(());
				};

				// Get the root graph and the offset of this graph's first node within it, recording a graph with no parent branch as a root.
				let (root, offset) =
					if let Some((root, offset)) = self.checkout.graph_offsets.get(&graph_id) {
						(root.clone(), *offset)
					} else {
						self.checkout.graph_roots.insert(graph_id.clone());
						(graph_id, 0)
					};

				match graph {
					// Record the root and offset of each child of a branch, which must not have been received before the branch.
					tg::graph::Data::Branch(branch) => {
						let mut child_offset = offset;
						for child in &branch.children {
							if self.checkout.graph_roots.contains(&child.graph) {
								return Err(tg::error!(
									branch = %id,
									child = %child.graph,
									"received a child of a graph branch before the branch"
								));
							}
							self.checkout
								.graph_offsets
								.insert(child.graph.clone(), (root.clone(), child_offset));
							child_offset += child.count.to_usize().unwrap();
						}
					},

					// Insert a checkout file for each file node of a leaf.
					tg::graph::Data::Leaf(leaf) => {
						for (local, node) in leaf.nodes.iter().enumerate() {
							let tg::graph::data::Node::File(file) = node else {
								continue;
							};
							let Some(contents) = &file.contents else {
								continue;
							};
							let pointer = tg::graph::data::Pointer {
								graph: root.clone(),
								index: offset + local,
								kind: tg::artifact::Kind::File,
							};
							let data = tg::file::Data::Pointer(pointer.clone());
							let Ok(bytes) = data.serialize() else {
								continue;
							};
							let id = tg::file::Id::new(&bytes);
							let dependencies =
								Self::checkout_file_dependencies(file, Some((&root, leaf, offset)));
							self.insert_checkout_file(
								contents.clone(),
								dependencies,
								id,
								file.executable,
								Some(pointer),
							);
						}
					},
				}
			},
			_ => {},
		}

		Ok(())
	}

	fn checkout_file_dependencies(
		file: &tg::graph::data::File,
		graph: Option<(&tg::graph::Id, &tg::graph::data::Leaf, usize)>,
	) -> Vec<tg::Id> {
		file.dependencies
			.values()
			.flatten()
			.filter_map(|dependency| dependency.node.as_ref())
			.filter_map(|edge| {
				let edge = match (graph, edge) {
					(Some((root, leaf, offset)), tg::graph::data::Edge::Index(index)) => {
						let node = leaf.nodes.get(index.checked_sub(offset)?)?;
						let pointer = tg::graph::data::Pointer {
							graph: root.clone(),
							index: *index,
							kind: node.kind(),
						};
						tg::graph::data::Edge::Pointer(pointer)
					},
					_ => edge.clone(),
				};
				match edge {
					tg::graph::data::Edge::Index(_) => None,
					tg::graph::data::Edge::Object(id) => {
						tg::artifact::Id::try_from(id.clone()).ok().map(Into::into)
					},
					tg::graph::data::Edge::Pointer(pointer) => {
						let pointer = pointer.clone();
						let kind = pointer.kind;
						let bytes = match kind {
							tg::artifact::Kind::Directory => {
								tg::directory::Data::Pointer(pointer).serialize().ok()?
							},
							tg::artifact::Kind::File => {
								tg::file::Data::Pointer(pointer).serialize().ok()?
							},
							tg::artifact::Kind::Symlink => {
								tg::symlink::Data::Pointer(pointer).serialize().ok()?
							},
						};
						Some(tg::Id::from(tg::artifact::Id::new(kind, &bytes)))
					},
				}
			})
			.collect()
	}

	fn insert_checkout_file(
		&mut self,
		contents: tg::blob::Id,
		dependencies: Vec<tg::Id>,
		id: tg::file::Id,
		executable: bool,
		pointer: Option<tg::graph::data::Pointer>,
	) {
		let files = self.checkout.files.entry(contents).or_default();
		let file = CheckoutFile {
			dependencies,
			executable,
			id,
			pointer,
		};
		if !files.contains(&file) {
			files.push(file);
		}
	}
}
