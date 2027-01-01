use {
	crate::{Component, request::RequestArg},
	futures::future,
	std::collections::BTreeMap,
	tangram_client::prelude::*,
	tangram_server_core::{Server, indexer::EnqueueArg},
};

#[derive(Default)]
struct Request {
	arg: EnqueueArg,
	size: usize,
}

enum Write {
	Archive(tangram_server_core::archive::Write),
	Index(tangram_index::Write),
}

/// Split a call's archive writes and index writes into args whose encoded writes fit in the request size, measuring each write by encoding it, so that a write larger than the request size is in an arg by itself.
pub(crate) fn split(arg: EnqueueArg, request_size: usize) -> tg::Result<Vec<EnqueueArg>> {
	let mut args = Vec::new();
	let mut request = Request::default();
	let mut buffer = Vec::new();
	let writes = arg
		.archive
		.writes
		.into_iter()
		.map(Write::Archive)
		.chain(arg.index.writes.into_iter().map(Write::Index));
	for write in writes {
		buffer.clear();
		match &write {
			Write::Archive(write) => tangram_serialize::to_writer(&mut buffer, write),
			Write::Index(write) => tangram_serialize::to_writer(&mut buffer, write),
		}
		.map_err(|error| {
			tg::error!(
				!error,
				"failed to serialize an archive write or an index write"
			)
		})?;
		let size = buffer.len();
		if !request.is_empty() && request.size + size > request_size {
			args.push(std::mem::take(&mut request).arg);
		}
		request.size += size;
		match write {
			Write::Archive(write) => request.arg.archive.writes.push(write),
			Write::Index(write) => request.arg.index.writes.push(write),
		}
	}
	if !request.is_empty() {
		args.push(request.arg);
	}

	Ok(args)
}

impl Component {
	#[tracing::instrument(name = "indexer.enqueue", level = "debug", skip_all, fields(archive = arg.archive.writes.len(), index = arg.index.writes.len()), err(level = "debug"))]
	pub(crate) async fn enqueue(&self, server: &Server, arg: EnqueueArg) -> tg::Result<()> {
		// Group the archive writes and the index writes by the indexer that they target, which is chosen by an index write's affinity, or at random for an archive write or an index write without one.
		let start = tangram_server_service::discovery::start();
		let groups = group(arg, start);

		// Split each group into requests that fit in a NATS message, and send a group as one request through the memory messenger.
		let mut requests = Vec::new();
		for (start, arg) in groups {
			for request in requests_for_messenger(&server.config, arg)? {
				requests.push((start, request));
			}
		}

		// Send each request to its target indexer and keep that placement across service retries.
		let requests = requests
			.into_iter()
			.map(|(start, arg)| self.enqueue_request(server, start, arg));
		future::try_join_all(requests).await?;

		Ok(())
	}

	async fn enqueue_request(
		&self,
		server: &Server,
		start: u64,
		arg: EnqueueArg,
	) -> tg::Result<()> {
		let retry = server.config.indexer.enqueue.retry.clone().into();
		let (_, output) = self
			.indexers
			.retry(
				server,
				&mut tangram_futures::retry::Retries::new(retry),
				tangram_server_service::discovery::Target::Any(start),
				|indexer, id| {
					let arg = RequestArg::Enqueue(arg.clone());
					async move {
						let response = self
							.send_indexer_request(server, &indexer, &id, arg)
							.await
							.map_err(|source| {
								tg::error!(!source, "failed to send an indexer request")
							})?;
						Ok(response)
					}
				},
			)
			.await?;
		output
			.map_err(|source| {
				tg::error!(
					!source,
					"the indexer failed to enqueue the archive writes and the index writes"
				)
			})?
			.try_unwrap_enqueue()
			.map_err(|_| tg::error!("expected an enqueue response"))?;

		Ok(())
	}
}

impl Request {
	fn is_empty(&self) -> bool {
		self.arg.archive.is_empty() && self.arg.index.is_empty()
	}
}

/// Route each index write by its first affinity. Archive writes and writes without an affinity use the call's start.
fn group(arg: EnqueueArg, start: u64) -> BTreeMap<u64, EnqueueArg> {
	let mut groups = BTreeMap::<u64, EnqueueArg>::new();
	if !arg.archive.is_empty() {
		groups.entry(start).or_default().archive = arg.archive;
	}
	for write in arg.index.writes {
		let target = write
			.affinities()
			.next()
			.map_or(start, |affinity| affinity.stable_hash());
		groups.entry(target).or_default().index.writes.push(write);
	}
	groups
}

/// Split a group into requests that fit in a NATS message when the messenger is NATS, which encodes each request, and send it as one request through the memory messenger, which passes it through without encoding.
fn requests_for_messenger(
	config: &tangram_server_core::Config,
	arg: EnqueueArg,
) -> tg::Result<Vec<EnqueueArg>> {
	match &config.messenger {
		tangram_server_core::config::Messenger::Memory(_) => Ok(vec![arg]),
		tangram_server_core::config::Messenger::Nats(_) => {
			split(arg, config.indexer.enqueue.request_size)
		},
	}
}

#[cfg(test)]
mod tests {
	use {
		super::{group, requests_for_messenger, split},
		tangram_client::prelude::*,
		tangram_server_core::indexer::EnqueueArg,
	};

	fn index_write() -> tangram_index::Write {
		tangram_index::Write::DeleteCheckout(Box::new(tangram_index::checkout::delete::Arg {
			id: tg::tag::Id::new().into(),
		}))
	}

	fn size(write: &tangram_index::Write) -> usize {
		tangram_serialize::to_vec(write).unwrap().len()
	}

	fn counts(arg: EnqueueArg, request_size: usize) -> Vec<(usize, usize)> {
		split(arg, request_size)
			.unwrap()
			.into_iter()
			.map(|arg| (arg.archive.writes.len(), arg.index.writes.len()))
			.collect()
	}

	#[test]
	fn packs_whole_writes_into_requests_up_to_the_request_size() {
		let writes = Vec::from_fn(5, |_| index_write());
		assert!(writes.iter().all(|write| size(write) == size(&writes[0])));
		let request_size = 2 * size(&writes[0]);
		let index = tangram_index::write::Arg { writes };
		let arg = EnqueueArg {
			archive: tangram_server_core::archive::write::Arg::default(),
			index,
		};
		assert_eq!(counts(arg, request_size), [(0, 2), (0, 2), (0, 1)]);
	}

	#[test]
	fn packs_archive_writes_and_index_writes_into_one_request() {
		let write = tangram_server_core::archive::Write {
			object: tg::blob::Id::new(b"blob").into(),
			put: [0; 16],
		};
		let archive = tangram_server_core::archive::write::Arg {
			writes: vec![write],
		};
		let index = tangram_index::write::Arg {
			writes: vec![index_write()],
		};
		let arg = EnqueueArg { archive, index };
		assert_eq!(counts(arg, usize::MAX), [(1, 1)]);
	}

	#[test]
	fn puts_an_oversized_write_in_a_request_by_itself() {
		let writes = Vec::from_fn(3, |_| index_write());
		let request_size = size(&writes[0]) - 1;
		let index = tangram_index::write::Arg { writes };
		let arg = EnqueueArg {
			archive: tangram_server_core::archive::write::Arg::default(),
			index,
		};
		assert_eq!(counts(arg, request_size), [(0, 1), (0, 1), (0, 1)]);
	}

	#[test]
	fn sends_no_requests_without_archive_writes_or_index_writes() {
		let arg = EnqueueArg {
			archive: tangram_server_core::archive::write::Arg::default(),
			index: tangram_index::write::Arg::default(),
		};
		assert!(split(arg, 1).unwrap().is_empty());
	}

	#[test]
	fn splits_requests_only_for_the_nats_messenger() {
		let writes = Vec::from_fn(3, |_| index_write());
		let mut config = tangram_server_core::Config::default();
		config.indexer.enqueue.request_size = size(&writes[0]);
		let arg = EnqueueArg {
			archive: tangram_server_core::archive::write::Arg::default(),
			index: tangram_index::write::Arg { writes },
		};

		// The memory messenger sends the group as one request.
		let requests = requests_for_messenger(&config, arg.clone()).unwrap();
		assert_eq!(requests.len(), 1);
		assert_eq!(requests[0].index.writes.len(), 3);

		// The NATS messenger splits the group by the request size.
		config.messenger = tangram_server_core::config::Messenger::Nats(
			tangram_server_core::config::NatsMessenger::default(),
		);
		let requests = requests_for_messenger(&config, arg).unwrap();
		assert_eq!(requests.len(), 3);
	}

	fn sandbox_put(id: &tg::sandbox::Id) -> tangram_index::Write {
		let arg = tangram_index::sandbox::put::Arg {
			account: None,
			created_at: 0,
			data: None,
			id: id.clone(),
			location: None,
			permissions: Vec::new(),
			principal: tg::Principal::Sandbox(id.clone()),
			process: None,
			processes: None,
			queue: None,
			runner: None,
			scheduler: None,
			sequence: 0,
			stopped_boot: None,
			stopped_usage: None,
			touched_at: 0,
		};
		tangram_index::Write::PutSandbox(Box::new(arg))
	}

	#[test]
	fn siblings_route_by_parent_and_keep_their_sandbox_affinities() {
		let parent = tg::process::Id::new();
		let child = |sandbox: &tg::sandbox::Id| {
			let id = tg::process::Id::new();
			let command = tg::object::Id::from(tg::blob::Id::new(b"command"));

			tangram_index::process::put::Arg {
				account: None,
				boot: None,
				cached: false,
				captures: tangram_index::capture::Captures::default(),
				children: None,
				command: Some(vec![command.clone()]),
				command_id: command,
				data: None,
				error: None,
				id: id.clone(),
				location: None,
				log: None,
				metadata: tg::process::Metadata::default(),
				name: tg::Name::default(),
				output: None,
				parent: Some(parent.clone()),
				parent_process: None,
				permissions: Vec::new(),
				principal: tg::Principal::Process(id),
				queue: None,
				sandbox: Some(sandbox.clone()),
				sequence: 0,
				storage: tg::process::storage::Set::NODE,
				strict: false,
				time_to_touch: std::time::Duration::ZERO,
				touched_at: 0,
			}
		};
		let a = tg::sandbox::Id::new();
		let b = tg::sandbox::Id::new();
		let first = tangram_index::Write::PutProcess(Box::new(child(&a)));
		let mut second = sandbox_put(&b);
		let tangram_index::Write::PutSandbox(arg) = &mut second else {
			unreachable!()
		};
		arg.process = Some(Box::new(child(&b)));
		let affinity = tangram_index::Affinity::Parent(parent.clone());
		for (write, sandbox) in [(&first, a), (&second, b)] {
			assert!(write.affinities().eq([
				affinity.clone(),
				tangram_index::Affinity::Sandbox(sandbox),
				tangram_index::Affinity::Process(write.process().unwrap().id.clone()),
			]));
		}

		// A child that carries its parent's put has the affinity of the parent's sandbox too.
		let a = tg::sandbox::Id::new();
		let b = tg::sandbox::Id::new();
		let mut parent_process = child(&b);
		parent_process.id = parent.clone();
		parent_process.parent = None;
		let mut third = child(&a);
		third.children = Some(Vec::new());
		third.parent_process = Some(Box::new(parent_process));
		let id = third.id.clone();
		let third = tangram_index::Write::PutProcess(Box::new(third));
		assert!(third.affinities().eq([
			affinity.clone(),
			tangram_index::Affinity::Sandbox(a),
			tangram_index::Affinity::Sandbox(b),
			tangram_index::Affinity::Process(parent),
			tangram_index::Affinity::Process(id.clone()),
			tangram_index::Affinity::Parent(id),
		]));

		let arg = tangram_index::write::Arg {
			writes: vec![first, second, third],
		};
		let groups = group(EnqueueArg::with_index(arg), 0);
		assert_eq!(groups.len(), 1);
		assert_eq!(groups[&affinity.stable_hash()].index.writes.len(), 3);
	}

	#[test]
	fn groups_the_writes_of_a_sandbox_by_its_affinity() {
		// Create the index writes of two sandboxes, an index write without an affinity, and an archive write.
		let a = tg::sandbox::Id::new();
		let b = tg::sandbox::Id::new();
		let archive = tangram_server_core::archive::Write {
			object: tg::blob::Id::new(b"blob").into(),
			put: [0; 16],
		};
		let archive = tangram_server_core::archive::write::Arg {
			writes: vec![archive],
		};
		let index = tangram_index::write::Arg {
			writes: vec![
				sandbox_put(&a),
				index_write(),
				sandbox_put(&b),
				sandbox_put(&a),
			],
		};
		let arg = EnqueueArg { archive, index };

		// The writes of each sandbox target the hash of its affinity, and the others target the start.
		let start = 7;
		let groups = group(arg, start);
		let hash_a = tangram_index::Affinity::Sandbox(a.clone()).stable_hash();
		let hash_b = tangram_index::Affinity::Sandbox(b.clone()).stable_hash();
		assert_eq!(groups.len(), 3);
		assert_eq!(groups[&hash_a].index.writes.len(), 2);
		assert!(groups[&hash_a].archive.is_empty());
		assert_eq!(groups[&hash_b].index.writes.len(), 1);
		assert_eq!(groups[&start].index.writes.len(), 1);
		assert_eq!(groups[&start].archive.writes.len(), 1);
	}

	#[test]
	fn groups_the_writes_of_a_call_without_affinities_at_the_start() {
		let index = tangram_index::write::Arg {
			writes: vec![index_write(), index_write()],
		};
		let arg = EnqueueArg {
			archive: tangram_server_core::archive::write::Arg::default(),
			index,
		};
		let groups = group(arg, 3);
		assert_eq!(groups.len(), 1);
		assert_eq!(groups[&3].index.writes.len(), 2);
	}
}
