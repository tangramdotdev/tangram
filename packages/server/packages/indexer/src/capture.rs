use {
	super::{Indexer, partition},
	futures::{FutureExt as _, future},
	std::{collections::BTreeMap, ops::ControlFlow},
	tangram_client::prelude::*,
	tangram_futures::task::Stopper,
	tangram_index::{
		capture::{Entry, enqueue},
		prelude::*,
	},
};

impl Indexer {
	pub(super) async fn capture_task(
		&self,
		config: &tangram_server_core::config::IndexerCapture,
		partition_start: u64,
		partition_end: u64,
		stopper: &Stopper,
	) -> tg::Result<()> {
		if config.batch_size == 0
			|| config.concurrency == 0
			|| config.max_nodes == 0
			|| config.poll_interval.is_zero()
		{
			return Err(tg::error!("invalid capture task configuration"));
		}
		if partition_start == partition_end {
			stopper.wait().await;
			return Ok(());
		}
		let futures = partition::ranges(partition_start, partition_end, config.concurrency)
			.map(|range| self.capture_partition_task(config, range.start, range.end, stopper));
		future::try_join_all(futures).await?;

		Ok(())
	}

	async fn capture_partition_task(
		&self,
		config: &tangram_server_core::config::IndexerCapture,
		partition_start: u64,
		partition_end: u64,
		stopper: &Stopper,
	) -> tg::Result<()> {
		loop {
			if stopper.stopped() {
				return Ok(());
			}

			// Register for a wake before reading, so that a wake during the read ends the next sleep.
			let wake = self.component.capture_wake.notified();
			tokio::pin!(wake);
			wake.as_mut().enable();

			let result = tokio::select! {
				() = stopper.wait() => return Ok(()),
				result = self.server.index.capture_batch(
					config.batch_size,
					partition_start,
					partition_end,
				) => result,
			};
			let entries = match result {
				Ok(entries) => entries,
				Err(error) => {
					tracing::error!(error = %error.trace(), "failed to read capture entries");
					tokio::select! {
						() = stopper.wait() => return Ok(()),
						() = tokio::time::sleep(config.retry_delay) => {},
					}
					continue;
				},
			};
			if entries.is_empty() {
				tokio::select! {
					() = stopper.wait() => return Ok(()),
					() = &mut wake => {},
					() = tokio::time::sleep(config.poll_interval) => {},
				}
				continue;
			}
			// A batch error must not prevent unrelated entries from completing.
			let mut failed = false;
			let (roots, mut remaining): (Vec<_>, Vec<_>) = entries
				.iter()
				.partition(|entry| self.can_batch_capture(&entry.arg));
			if !roots.is_empty() {
				let result = tokio::select! {
					() = stopper.wait() => return Ok(()),
					result = self.capture_process_roots(&roots) => result,
				};
				match result {
					Ok(pending) => remaining.extend(pending),
					Err(error) => {
						tracing::warn!(error = %error.trace(), "retrying the capture batch individually");
						remaining.extend(roots);
					},
				}
			}
			for entry in remaining {
				let flow = tokio::select! {
					() = stopper.wait() => return Ok(()),
					flow = self.capture_attempt(entry) => flow,
				};
				if let ControlFlow::Continue(error) = flow {
					tracing::error!(error = %error.trace(), "failed to capture permissions");
					failed = true;
				}
			}
			if failed {
				tokio::select! {
					() = stopper.wait() => return Ok(()),
					() = tokio::time::sleep(config.retry_delay) => {},
				}
			}
		}
	}

	fn can_batch_capture(&self, arg: &enqueue::Arg) -> bool {
		self.server.config.indexer.capture.max_nodes > 0
			&& arg.resource.kind() == tg::id::Kind::Process
			&& !arg.roots.is_empty()
	}

	/// Complete process captures with subtree access. Recheck incomplete
	/// proofs individually after the batch commits, since one capture can help another.
	async fn capture_process_roots<'a>(&self, entries: &[&'a Entry]) -> tg::Result<Vec<&'a Entry>> {
		let mut args = Vec::new();
		for entry in entries {
			let arg = &entry.arg;
			for root in &arg.roots {
				self.capture_checkpoint_with_resource("capture.started", arg, &root.node)
					.await;
				let verification = capture_verification(root, None)?.unwrap();
				args.push((arg.principal.to_subject(), verification));
			}
		}
		let outputs = self
			.server
			.verify_batch(self.server.context.origin, args)
			.await?;
		let mut pending = Vec::new();
		let mut complete = Vec::new();
		let mut permissions = Vec::new();
		let mut outputs = outputs.into_iter();
		let mut proven = Vec::new();
		for &entry in entries {
			let arg = &entry.arg;
			let mut all = true;
			for root in &arg.roots {
				let output = outputs.next().unwrap();
				let resource = &root.node;
				if !covers_subtree(resource, output.permissions) {
					all = false;
					continue;
				}
				self.capture_checkpoint_with_resource("capture.advance", arg, resource)
					.await;
				self.capture_checkpoint_with_resource("capture.write", arg, resource)
					.await;
				permissions.push(self.capture_permission(arg, resource, output.permissions)?);
				proven.push((arg, resource));
			}
			if all {
				complete.push(entry);
			} else {
				pending.push(entry);
			}
		}
		if !permissions.is_empty() {
			self.server.index.put_permissions(&permissions).await?;
			for (arg, resource) in proven {
				self.capture_checkpoint_with_resource("capture.written", arg, resource)
					.await;
				self.capture_checkpoint_with_resource("capture.advanced", arg, resource)
					.await;
			}
		}
		if !complete.is_empty() {
			let writes = complete.into_iter().map(Entry::delete).collect();
			self.server
				.index
				.write(tangram_index::write::Arg { writes })
				.await??;
		}
		tracing::debug!(
			roots = entries
				.iter()
				.map(|entry| entry.arg.roots.len())
				.sum::<usize>(),
			subtree = permissions.len(),
			"verified process capture roots"
		);
		Ok(pending)
	}

	fn capture_permission(
		&self,
		arg: &enqueue::Arg,
		resource: &tg::Id,
		permissions: tg::authorization::permission::Set,
	) -> tg::Result<tangram_index::permission::put::Arg> {
		let subject = match arg.resource.kind() {
			tg::id::Kind::Process => {
				let process = tg::process::Id::try_from(arg.resource.clone())?;
				tg::authorization::Subject::Process(process)
			},
			tg::id::Kind::Tag => {
				let tag = tg::tag::Id::try_from(arg.resource.clone())?;
				tg::authorization::Subject::Tag(tag)
			},
			_ => return Err(tg::error!("invalid capture resource")),
		};
		let permission = tangram_index::permission::put::Arg {
			created_at: self.server.clock.unix_timestamp(),
			permissions,
			resource: resource.clone(),
			source: tangram_index::permission::Source::Direct { expires_at: None },
			subject,
			time_to_touch: None,
			version: arg.version.clone(),
		};
		Ok(permission)
	}

	/// Capture an entry's permissions once and complete it, and return `Continue` if reading or writing the index failed, so that the entry is captured again.
	async fn capture_attempt(&self, entry: &Entry) -> ControlFlow<(), tg::Error> {
		// Capture the best permissions that the search finds, and end the capture with what it found if it fails for a reason that capturing again cannot fix.
		match self.capture_entry(entry).boxed().await {
			Ok(ControlFlow::Break(())) => (),
			Ok(ControlFlow::Continue(error)) => return ControlFlow::Continue(error),
			Err(error) => {
				tracing::error!(error = %error.trace(), "failed to capture permissions, so the capture ends with what it found");
			},
		}

		// Delete the entry.
		let arg = tangram_index::write::Arg {
			writes: vec![entry.delete()],
		};
		match self.server.index.write(arg).await {
			Ok(Ok(_)) => (),
			Ok(Err(error)) | Err(error) => return ControlFlow::Continue(error),
		}

		ControlFlow::Break(())
	}

	async fn capture_entry(&self, entry: &Entry) -> tg::Result<ControlFlow<(), tg::Error>> {
		let arg = &entry.arg;
		if let Some(version) = &arg.version {
			let id = tg::tag::Id::try_from(arg.resource.clone())?;
			let mut tags = match self.server.index.try_get_tags(&[id]).await {
				Ok(tags) => tags,
				Err(error) => return Ok(ControlFlow::Continue(error)),
			};
			if tags
				.pop()
				.unwrap()
				.is_none_or(|tag| tag.version != *version)
			{
				return Ok(ControlFlow::Break(()));
			}
		}
		if !self.can_batch_capture(arg) {
			for root in &arg.roots {
				self.capture_checkpoint_with_resource("capture.started", arg, &root.node)
					.await;
			}
		}
		// Give each root its own search budget, even when a queue entry holds several.
		let mut failure = None;
		for root in &arg.roots {
			match self.capture_root(arg, root).await {
				Ok(ControlFlow::Break(())) => {},
				Ok(ControlFlow::Continue(error)) => failure = Some(error),
				Err(error) => {
					tracing::error!(error = %error.trace(), "failed to capture the root, so the capture ends with what it found");
				},
			}
		}
		Ok(failure.map_or(ControlFlow::Break(()), ControlFlow::Continue))
	}

	async fn capture_root(
		&self,
		arg: &enqueue::Arg,
		root: &tg::node::Arg,
	) -> tg::Result<ControlFlow<(), tg::Error>> {
		// Capture the principal's grants without acting as the principal.
		let subject = arg.principal.to_subject();

		let mut stack = vec![root.clone()];
		let mut visited = BTreeMap::new();

		// Capture the permissions of each root, and descend into its children unless its permissions cover its subtree or its search is exhausted, in which case the capture keeps what the search found.
		let max_nodes = self.server.config.indexer.capture.max_nodes;
		let mut error = None;
		let mut nodes = 0;
		while let Some(root) = stack.pop() {
			// Check another path to a shared node without repeating the permission search.
			let previous = visited.get(&root.node).copied();
			let Some(verification) = capture_verification(&root, previous)? else {
				continue;
			};

			// End the capture with what it found once it has verified the maximum number of nodes.
			if nodes == max_nodes {
				tracing::error!(resource = %arg.resource, %max_nodes, "the capture reached the maximum number of nodes, so it ends with the permissions that it found");
				break;
			}
			nodes += 1;

			let output = match self
				.server
				.verify(self.server.context.origin, subject.clone(), verification)
				.boxed()
				.await
			{
				Ok(output) => output,
				Err(source) => {
					error.get_or_insert(source);
					continue;
				},
			};
			// Only a stronger proof can add a grant or open a new subtree.
			if previous.is_some_and(|permissions| permissions.contains(output.permissions)) {
				continue;
			}
			let mut permissions = output.permissions;
			if let Some(previous) = previous {
				permissions.insert(previous);
			}
			visited.insert(root.node.clone(), permissions);
			if let ControlFlow::Continue(source) = self
				.capture_permissions(arg, &root.node, output.permissions)
				.await?
			{
				error.get_or_insert(source);
				continue;
			}
			if output.outcome == tangram_server_core::authorization::Outcome::Exhausted {
				continue;
			}
			if covers_subtree(&root.node, output.permissions) || output.permissions.is_empty() {
				continue;
			}
			tracing::debug!("reading children for permission capture");
			let children = match self.try_get_capture_children(root).boxed().await {
				Ok(Some(children)) => children,
				Ok(None) => continue,
				Err(source) => {
					error.get_or_insert(source);
					continue;
				},
			};
			stack.extend(children.into_iter().rev());
		}
		// Capture the entry again if reading or writing the index failed.
		if let Some(error) = error {
			return Ok(ControlFlow::Continue(error));
		}

		Ok(ControlFlow::Break(()))
	}

	async fn capture_permissions(
		&self,
		arg: &enqueue::Arg,
		resource: &tg::Id,
		permissions: tg::authorization::permission::Set,
	) -> tg::Result<ControlFlow<(), tg::Error>> {
		self.capture_checkpoint_with_resource("capture.advance", arg, resource)
			.await;
		if !permissions.is_empty() {
			self.capture_checkpoint_with_resource("capture.write", arg, resource)
				.await;
			let permission = self.capture_permission(arg, resource, permissions)?;
			if let Err(error) = self.server.index.put_permissions(&[permission]).await {
				return Ok(ControlFlow::Continue(error));
			}
			self.capture_checkpoint_with_resource("capture.written", arg, resource)
				.await;
		}
		self.capture_checkpoint_with_resource("capture.advanced", arg, resource)
			.await;

		Ok(ControlFlow::Break(()))
	}

	async fn try_get_capture_children(
		&self,
		root: tg::node::Arg,
	) -> tg::Result<Option<Vec<tg::node::Arg>>> {
		let resource = &root.node;
		let mut ancestors = root.ancestors;
		ancestors.push(resource.clone());
		let limit = self
			.server
			.config
			.verification
			.permissions
			.max_ancestor_hints;
		ancestors.drain(..ancestors.len().saturating_sub(limit));
		if resource.kind().is_object() {
			let id = tg::object::Id::try_from(resource.clone())?;
			let children = self.server.index.try_get_object_children(&id).await?;
			return Ok(children.map(|children| {
				children
					.into_iter()
					.map(|id| tg::node::Arg::new(id.into(), ancestors.clone()))
					.collect()
			}));
		}
		let id = tg::process::Id::try_from(resource.clone())?;
		let children = self
			.server
			.index
			.try_get_process_children_and_objects(&id)
			.await?;
		Ok(children
			.filter(|children| children.complete)
			.map(|children| {
				children
					.nodes
					.into_iter()
					.map(|child| tg::node::Arg::new(child.node, ancestors.clone()))
					.collect()
			}))
	}

	async fn capture_checkpoint_with_resource(
		&self,
		name: &str,
		arg: &enqueue::Arg,
		resource: &tg::Id,
	) {
		if let Some(version) = &arg.version {
			tangram_server_core::checkpoint!(self.server, name, tag = %arg.resource, %version, %resource).await;
		} else {
			tangram_server_core::checkpoint!(self.server, name, process = %arg.resource, %resource)
				.await;
		}
	}
}

fn capture_verification(
	root: &tg::node::Arg,
	previous: Option<tg::authorization::permission::Set>,
) -> tg::Result<Option<tangram_server_core::verify::Arg>> {
	if let Some(permissions) = previous
		&& (root.ancestors.is_empty() || covers_subtree(&root.node, permissions))
	{
		return Ok(None);
	}
	let requested = requested_permissions(&root.node)?;
	let arg = tangram_server_core::verify::Arg::new(root.clone())
		.required(requested)
		.search(previous.is_none());
	Ok(Some(arg))
}

fn requested_permissions(resource: &tg::Id) -> tg::Result<tg::authorization::permission::Set> {
	let mut permissions = node_permission(resource)?;
	if tg::object::Id::try_from(resource.clone()).is_ok() {
		permissions.insert(
			tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Subtree,
			)
			.into(),
		);
	} else {
		let mut requested = tg::authorization::permission::process::Set::all();
		requested.remove(tg::authorization::permission::process::Set::PARENT);
		permissions.insert(tg::authorization::permission::Set::Process(requested));
	}
	Ok(permissions)
}

fn node_permission(resource: &tg::Id) -> tg::Result<tg::authorization::permission::Set> {
	if tg::object::Id::try_from(resource.clone()).is_ok() {
		Ok(tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Node,
		)
		.into())
	} else if tg::process::Id::try_from(resource.clone()).is_ok() {
		Ok(tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::Node,
		)
		.into())
	} else {
		Err(tg::error!(
			"a capture resource must be an object or process"
		))
	}
}

fn covers_subtree(resource: &tg::Id, permissions: tg::authorization::permission::Set) -> bool {
	if tg::object::Id::try_from(resource.clone()).is_ok() {
		permissions.contains(tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		))
	} else {
		let requested = [
			tg::authorization::permission::process::Permission::Subtree,
			tg::authorization::permission::process::Permission::SubtreeCommandObjects,
			tg::authorization::permission::process::Permission::SubtreeErrorObjects,
			tg::authorization::permission::process::Permission::SubtreeLogObjects,
			tg::authorization::permission::process::Permission::SubtreeOutputObjects,
		];
		requested.into_iter().all(|permission| {
			permissions.contains(tg::authorization::Permission::Process(permission))
		})
	}
}

#[cfg(test)]
mod tests {
	use {super::capture_verification, tangram_client::prelude::*};

	#[test]
	fn shared_objects_check_another_path_without_searching_again() {
		let id = tg::Id::from(tg::blob::Id::new(b"shared"));
		let bare = tg::node::Arg::with_node(id.clone());
		let parent = tg::Id::from(tg::directory::Id::new(b"parent"));
		let hinted = tg::node::Arg::new(id, vec![parent.clone()]);
		let node = tg::authorization::permission::Set::Object(
			tg::authorization::permission::object::Set::NODE,
		);
		let subtree = tg::authorization::permission::Set::Object(
			tg::authorization::permission::object::Set::SUBTREE,
		);
		assert!(capture_verification(&bare, None).unwrap().unwrap().search);
		assert!(capture_verification(&bare, Some(node)).unwrap().is_none());
		let retry = capture_verification(&hinted, Some(node)).unwrap().unwrap();
		assert!(!retry.search);
		assert_eq!(retry.ancestors, [parent]);
		assert!(
			capture_verification(&hinted, Some(subtree))
				.unwrap()
				.is_none()
		);
	}
}
