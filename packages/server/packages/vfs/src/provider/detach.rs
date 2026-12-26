use super::*;

#[derive(deser::Deserialize, deser::Serialize)]
pub(crate) struct Snapshot {
	authorities: Vec<Link>,
	authorizations: Authorizations,
	directories: BTreeMap<u64, DirectorySnapshot<usize>>,
	files: BTreeMap<u64, FileHandle<usize>>,
	handle_count: u64,
	nodes: State<usize>,
	principal: Option<tg::Principal>,
}

#[derive(deser::Deserialize, deser::Serialize)]
struct Link {
	expires_at: i64,
	id: tg::object::Id,
	parent: Option<usize>,
	path: Vec<tg::Id>,
	previous: Vec<usize>,
	proven: bool,
}

#[derive(Default)]
struct Links {
	ids: HashMap<*const Authority, usize>,
	values: Vec<Arc<Authority>>,
}

impl Provider {
	pub(crate) fn detach(&self) -> Snapshot {
		// Intern the authority graph once, including shared and alternate paths.
		let mut links = Links::default();
		let mut intern = |value: &Arc<Authority>| links.intern(value);
		let nodes = self.nodes.state.lock().unwrap().map(&mut intern);
		let directories = self
			.directory_handles
			.iter()
			.map(|item| (*item.key(), item.value().map(&mut intern)))
			.collect();
		let files = self
			.file_handles
			.iter()
			.map(|item| (*item.key(), item.value().map(&mut intern)))
			.collect();
		Snapshot {
			authorities: links.finish(),
			authorizations: std::mem::take(&mut *self.authorizations.lock().unwrap()),
			directories,
			files,
			handle_count: self.handle_count.load(Ordering::Relaxed),
			nodes,
			principal: self.principal.lock().unwrap().clone(),
		}
	}

	pub(crate) fn restore(&self, snapshot: Snapshot) -> tg::Result<()> {
		let authorities = snapshot
			.authorities
			.iter()
			.map(|link| {
				let path = tg::object::Ancestor::from_ids(&link.path)
					.ok_or_else(|| tg::error!("missing the authority path"))?;
				let authority = Authority {
					expires_at: AtomicI64::new(link.expires_at),
					has_previous: AtomicBool::new(!link.previous.is_empty()),
					id: link.id.clone(),
					parent: Mutex::new(None),
					path: Mutex::new(path),
					previous: Mutex::new(Vec::new()),
					proven: AtomicBool::new(link.proven),
				};
				Ok(Arc::new(authority))
			})
			.collect::<tg::Result<Vec<_>>>()?;
		let mut resolve = |index: &usize| authorities[*index].clone();
		for (authority, link) in authorities.iter().zip(snapshot.authorities) {
			*authority.parent.lock().unwrap() = link.parent.as_ref().map(resolve);
			*authority.previous.lock().unwrap() = link.previous.iter().map(resolve).collect();
		}
		*self.nodes.state.lock().unwrap() = snapshot.nodes.map(&mut resolve);
		for (handle, dir) in snapshot.directories {
			self.directory_handles.insert(handle, dir.map(&mut resolve));
		}
		for (handle, file) in snapshot.files {
			self.file_handles.insert(handle, file.map(&mut resolve));
		}
		self.handle_count
			.store(snapshot.handle_count, Ordering::Relaxed);
		*self.authorizations.lock().unwrap() = snapshot.authorizations;
		*self.principal.lock().unwrap() = snapshot.principal;
		Ok(())
	}
}

impl Links {
	fn intern(&mut self, value: &Arc<Authority>) -> usize {
		*self.ids.entry(Arc::as_ptr(value)).or_insert_with(|| {
			self.values.push(value.clone());
			self.values.len() - 1
		})
	}

	fn finish(mut self) -> Vec<Link> {
		let mut links = Vec::new();
		while let Some(value) = self.values.get(links.len()).cloned() {
			let link = Link {
				expires_at: value.expires_at.load(Ordering::Relaxed),
				id: value.id.clone(),
				parent: value.parent().as_ref().map(|p| self.intern(p)),
				path: value.path().ids(),
				previous: value
					.previous
					.lock()
					.unwrap()
					.iter()
					.map(|p| self.intern(p))
					.collect(),
				proven: value.proven.load(Ordering::Relaxed),
			};
			links.push(link);
		}
		links
	}
}

impl<A> State<A> {
	fn map<B>(&self, f: &mut impl FnMut(&A) -> B) -> State<B> {
		let nodes = self
			.nodes
			.iter()
			.map(|(id, node)| {
				let node = Node {
					artifact: node.artifact.as_ref().map(|a| a.map(f)),
					attrs: node.attrs,
					children: node.children.clone(),
					dependencies: node.dependencies.iter().map(|a| a.map(f)).collect(),
					depth: node.depth,
					lookup_count: node.lookup_count,
					name: node.name.clone(),
					named: node.named.clone(),
					parent: node.parent,
				};
				(*id, node)
			})
			.collect();
		State {
			next: self.next,
			nodes,
		}
	}
}

impl<A: Send + Sync> DirectorySnapshot<A> {
	fn map<B: Send + Sync>(&self, f: &mut impl FnMut(&A) -> B) -> DirectorySnapshot<B> {
		let entries = self.entries.as_ref().map(|entries| {
			entries
				.iter()
				.map(|entry| DirectorySnapshotEntry {
					artifact: entry.artifact.as_ref().map(|a| a.map(f)),
					kind: entry.kind,
					name: entry.name.clone(),
					named: entry.named.clone(),
					node: entry.node,
				})
				.collect()
		});
		DirectorySnapshot {
			depth: self.depth,
			entries,
			named: self.named.clone(),
			named_directory: self.named_directory,
			node: self.node,
			pageable: self.pageable,
			parent: self.parent,
		}
	}
}

impl<A> ArtifactState<A> {
	fn map<B>(&self, f: &mut impl FnMut(&A) -> B) -> ArtifactState<B> {
		ArtifactState {
			authority: f(&self.authority),
			data: self.data.clone(),
			id: self.id.clone(),
		}
	}
}

impl<A> FileHandle<A> {
	fn map<B>(&self, f: &mut impl FnMut(&A) -> B) -> FileHandle<B> {
		FileHandle {
			authority: f(&self.authority),
			blob: self.blob.clone(),
		}
	}
}
