use {
	crate::Session,
	std::collections::BTreeSet,
	tangram_client::prelude::*,
	tangram_index::{prelude::*, process::object::Kind, verify::facts::Request},
};

/// The maximum depth to search above an object.
const MAX_DEPTH: usize = 8;

/// The maximum number of objects to search at each depth.
const MAX_OBJECTS: usize = 16;

/// The maximum number of processes to read for each object or process.
const MAX_PROCESSES: usize = 256;

impl Session {
	/// Renew the caller's permission on an object that it got from a remote cache hit, which the remote caches only temporarily. Find the process that produced the object, or an object that contains it, and read the process and the objects down to the object from the remote again, so that the remote caches the permission again. Return whether the process was found.
	pub async fn try_renew_remote_object_permission(
		&self,
		client: &tg::Session,
		remote: &tg::location::Remote,
		id: &tg::object::Id,
	) -> tg::Result<bool> {
		// Get the owner whose remotes the caller uses.
		let Some(owner) = self
			.server
			.components
			.remote
			.try_resolve_remote_context_principal(self, &self.context.principal)
			.await?
		else {
			return Ok(false);
		};

		// Search from the object through the objects that contain it, where each path ends at the object.
		let mut visited = BTreeSet::from([id.clone()]);
		let mut paths = vec![vec![id.clone()]];
		let index = &self.server.index;
		for _ in 0..=MAX_DEPTH {
			// Get the processes that produced the first object of each path.
			let requests = paths
				.iter()
				.map(|path| Request::ObjectProcesses {
					after: None,
					limit: MAX_PROCESSES,
					object: path[0].clone(),
				})
				.collect();
			let outputs = index.read_verification_facts(requests).await?;
			let mut candidates = Vec::new();
			for (path, output) in std::iter::zip(&paths, outputs) {
				let (_, processes) = output.into_object_processes()?;
				for (process, kind) in processes {
					if matches!(kind, Kind::Error | Kind::Output) {
						candidates.push((process, path));
					}
				}
			}

			// Read the first process that the remote still has.
			for (process, path) in candidates {
				if !self
					.is_remote_child_of_owner(&process, &remote.name, &owner)
					.await?
				{
					continue;
				}
				let location = tg::Location::Local(tg::location::Local {
					region: remote.region.clone(),
				});
				let location = Some(tg::location::Arg::from(location));
				let arg = tg::process::get::Arg {
					location: location.clone(),
					..Default::default()
				};
				let output = client.try_get_process(&process, arg).await.map_err(
					|error| tg::error!(!error, %process, remote = %remote.name, "failed to get the process"),
				)?;
				if output.is_none() {
					continue;
				}

				// Read each object above the object, because reading an object renews the permission on its children.
				for object in &path[..path.len() - 1] {
					let arg = tg::object::get::Arg {
						location: location.clone(),
						..Default::default()
					};
					client.try_get_object(object, arg).await.map_err(
						|error| tg::error!(!error, %object, remote = %remote.name, "failed to get the object"),
					)?;
				}

				return Ok(true);
			}

			// Extend each path with the parents of its first object.
			let requests = paths
				.iter()
				.map(|path| Request::ObjectParents {
					after: None,
					limit: MAX_OBJECTS,
					object: path[0].clone(),
				})
				.collect();
			let outputs = index.read_verification_facts(requests).await?;
			let mut parents = Vec::new();
			for (path, output) in std::iter::zip(&paths, outputs) {
				let (_, ids) = output.into_ids()?;
				for id in ids {
					let id = tg::object::Id::try_from(id)?;
					if parents.len() < MAX_OBJECTS && visited.insert(id.clone()) {
						parents.push(std::iter::once(id).chain(path.iter().cloned()).collect());
					}
				}
			}
			if parents.is_empty() {
				break;
			}
			paths = parents;
		}

		Ok(false)
	}

	/// Determine whether a process is from the remote and is a child of one of the owner's processes, so that another owner's process is not sent to the owner's remote.
	async fn is_remote_child_of_owner(
		&self,
		id: &tg::process::Id,
		remote: &str,
		owner: &tg::Principal,
	) -> tg::Result<bool> {
		let index = &self.server.index;
		let process = index.try_get_process(id).await?;
		if !process.is_some_and(|process| {
			matches!(process.location, Some(tg::Location::Remote(location)) if location.name == remote)
		}) {
			return Ok(false);
		}
		let request = Request::ProcessParents {
			after: None,
			limit: MAX_PROCESSES,
			process: id.clone(),
		};
		let mut parents = Vec::new();
		for output in index.read_verification_facts(vec![request]).await? {
			let (_, ids) = output.into_ids()?;
			for id in ids {
				parents.push(tg::process::Id::try_from(id)?);
			}
		}
		let parents = index.try_get_processes(&parents).await?;
		let owned = parents
			.iter()
			.flatten()
			.any(|parent| parent.status.is_some() && &parent.owner == owner);

		Ok(owned)
	}
}
