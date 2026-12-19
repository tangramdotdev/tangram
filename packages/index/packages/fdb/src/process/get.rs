use {
	crate::{Index, Key, Kind},
	foundationdb as fdb,
	foundationdb_tuple::Subspace,
	futures::TryStreamExt as _,
	num_traits::ToPrimitive as _,
	std::{
		collections::{BTreeMap, BTreeSet},
		ops::ControlFlow,
	},
	tangram_client::prelude::*,
};

impl Index {
	pub(crate) async fn try_get_cached_processes_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		command: &tg::object::Id,
	) -> tg::Result<
		ControlFlow<
			Vec<(
				tg::process::Id,
				tangram_index::process::Process,
				tg::process::Data,
			)>,
			fdb::FdbError,
		>,
	> {
		let processes = crate::propagate!(
			crate::page::collect(|after| async move {
				Self::get_command_cacheable_processes_page_with_transaction(
					txn,
					subspace,
					command,
					after.as_deref(),
					crate::page::PAGE_SIZE,
				)
				.await
			})
			.await
		);
		let processes = {
			let result =
				futures::future::try_join_all(processes.into_iter().map(|process| async move {
					let output = crate::propagate!(
						Self::try_get_process_with_data_with_transaction(txn, subspace, &process)
							.await
					);

					Ok::<_, tg::Error>(ControlFlow::Break((process, output)))
				}))
				.await;
			let results = result?;
			let mut values = Vec::with_capacity(results.len());
			for result in results {
				let value = match result {
					ControlFlow::Break(value) => value,
					ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
				};
				values.push(value);
			}
			values
		};
		let mut output = processes
			.into_iter()
			.filter_map(|(id, output)| {
				let (process, data) = output?;
				Some((id, process, data?))
			})
			.collect::<Vec<_>>();
		output.sort_unstable_by(|(a_id, _, a), (b_id, _, b)| {
			a.created_at.cmp(&b.created_at).then_with(|| a_id.cmp(b_id))
		});
		Ok(ControlFlow::Break(output))
	}

	pub(crate) async fn get_command_cacheable_processes_page_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		command: &tg::object::Id,
		after: Option<&[u8]>,
		limit: usize,
	) -> tg::Result<ControlFlow<crate::page::Page<tg::process::Id>, fdb::FdbError>> {
		let bytes = command.to_bytes();
		let prefix = Self::pack(
			subspace,
			&(
				Kind::CommandCacheableProcess.to_i32().unwrap(),
				bytes.as_ref(),
			),
		);
		let (entries, cursor) = crate::propagate!(
			Self::get_entry_page_with_transaction(txn, subspace, &prefix, after, limit).await
		);
		let processes = entries
			.into_iter()
			.map(|(key, _)| {
				let Key::Process(crate::process::Key::CommandCacheableProcess { process, .. }) =
					key
				else {
					return Err(tg::error!("unexpected key type"));
				};
				Ok(process)
			})
			.collect::<tg::Result<Vec<_>>>()?;

		Ok(ControlFlow::Break((processes, cursor)))
	}

	pub(crate) async fn process_has_ancestor_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		process: &tg::process::Id,
		ancestor: &tg::process::Id,
	) -> tg::Result<ControlFlow<bool, fdb::FdbError>> {
		let mut seen = BTreeSet::from([process.clone()]);
		let mut processes = vec![process.clone()];
		while !processes.is_empty() {
			let parents = {
				let result = futures::future::try_join_all(processes.iter().map(|process| {
					crate::page::collect(move |after| async move {
						Self::get_process_parents_page_with_transaction(
							txn,
							subspace,
							process,
							after.as_deref(),
							crate::page::PAGE_SIZE,
						)
						.await
					})
				}))
				.await;
				let results = result?;
				let mut values = Vec::with_capacity(results.len());
				for result in results {
					let value = match result {
						ControlFlow::Break(value) => value,
						ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
					};
					values.push(value);
				}
				values
			};
			processes = Vec::new();
			for parent in parents.into_iter().flatten() {
				if &parent == ancestor {
					return Ok(ControlFlow::Break(true));
				}
				if seen.insert(parent.clone()) {
					processes.push(parent);
				}
			}
		}
		Ok(ControlFlow::Break(false))
	}

	pub(crate) async fn try_get_processes_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		ids: &[tg::process::Id],
	) -> tg::Result<ControlFlow<Vec<Option<tangram_index::process::Process>>, fdb::FdbError>> {
		let processes = {
			let result = futures::future::try_join_all(
				ids.iter()
					.map(|id| Self::try_get_process_with_transaction(txn, subspace, id)),
			)
			.await;
			let results = result?;
			let mut values = Vec::with_capacity(results.len());
			for result in results {
				let value = match result {
					ControlFlow::Break(value) => value,
					ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
				};
				values.push(value);
			}
			values
		};

		Ok(ControlFlow::Break(processes))
	}

	pub(crate) async fn try_get_processes_with_data_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		ids: &[tg::process::Id],
	) -> tg::Result<
		ControlFlow<
			Vec<Option<(tangram_index::process::Process, Option<tg::process::Data>)>>,
			fdb::FdbError,
		>,
	> {
		let processes = {
			let result = futures::future::try_join_all(
				ids.iter()
					.map(|id| Self::try_get_process_with_data_with_transaction(txn, subspace, id)),
			)
			.await;
			let results = result?;
			let mut values = Vec::with_capacity(results.len());
			for result in results {
				let value = match result {
					ControlFlow::Break(value) => value,
					ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
				};
				values.push(value);
			}
			values
		};

		Ok(ControlFlow::Break(processes))
	}

	pub(crate) async fn try_get_process_with_data_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::process::Id,
	) -> tg::Result<
		ControlFlow<
			Option<(tangram_index::process::Process, Option<tg::process::Data>)>,
			fdb::FdbError,
		>,
	> {
		// Read the process and its data concurrently.
		let process = Self::try_get_process_with_transaction(txn, subspace, id);
		let data = Self::try_get_process_data_with_transaction(txn, subspace, id);
		let (process, data) = futures::future::try_join(process, data).await?;
		let process = match process {
			ControlFlow::Break(process) => process,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		let data = match data {
			ControlFlow::Break(data) => data,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		let output = process.map(|process| (process, data));

		Ok(ControlFlow::Break(output))
	}

	pub(crate) async fn try_get_process_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::process::Id,
	) -> tg::Result<ControlFlow<Option<tangram_index::process::Process>, fdb::FdbError>> {
		let key = Key::Process(crate::process::Key::Process(id.clone()));
		let key = Self::pack(subspace, &key);
		let result = txn.get(&key, false).await;
		let bytes = crate::retry!(result);
		let Some(bytes) = bytes else {
			return Ok(ControlFlow::Break(None));
		};
		let process = Some(tangram_index::process::Process::deserialize(&bytes)?);

		Ok(ControlFlow::Break(process))
	}

	pub(crate) async fn try_get_process_data_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::process::Id,
	) -> tg::Result<ControlFlow<Option<tg::process::Data>, fdb::FdbError>> {
		let bytes = id.to_bytes();
		let prefix = Self::pack(
			subspace,
			&(Kind::ProcessData.to_i32().unwrap(), bytes.as_ref()),
		);
		let range = fdb::RangeOption {
			mode: fdb::options::StreamingMode::WantAll,
			..fdb::RangeOption::from(&Subspace::from_bytes(prefix))
		};
		let result = txn
			.get_ranges_keyvalues(range, false)
			.try_collect::<Vec<_>>()
			.await;
		let entries = crate::retry!(result);
		if entries.is_empty() {
			return Ok(ControlFlow::Break(None));
		}
		let fragments = entries
			.iter()
			.map(|entry| entry.value())
			.collect::<Vec<_>>();
		let data = tangram_index::process::data::deserialize(&fragments)?;

		Ok(ControlFlow::Break(Some(data)))
	}

	pub(crate) async fn get_process_children_page_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::process::Id,
		after: Option<&[u8]>,
		limit: usize,
	) -> tg::Result<ControlFlow<crate::page::Page<tg::process::Id>, fdb::FdbError>> {
		let bytes = id.to_bytes();
		let prefix = Self::pack(
			subspace,
			&(Kind::ProcessChild.to_i32().unwrap(), bytes.as_ref()),
		);
		let (entries, cursor) = crate::propagate!(
			Self::get_entry_page_with_transaction(txn, subspace, &prefix, after, limit).await
		);
		let items = entries
			.into_iter()
			.map(|(key, _)| {
				let Key::Process(crate::process::Key::ProcessChild { child, .. }) = key else {
					return Err(tg::error!("unexpected key type"));
				};
				Ok(child)
			})
			.collect::<tg::Result<Vec<_>>>()?;

		Ok(ControlFlow::Break((items, cursor)))
	}

	pub(crate) async fn try_get_process_children_count_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::process::Id,
	) -> tg::Result<ControlFlow<Option<u64>, fdb::FdbError>> {
		let bytes = id.to_bytes();
		let prefix = Self::pack(
			subspace,
			&(Kind::ProcessChild.to_i32().unwrap(), bytes.as_ref()),
		);
		let (begin, end) = Subspace::from_bytes(prefix).range();
		let selector = fdb::KeySelector::last_less_than(end);
		let (process, key) = futures::join!(
			Self::try_get_process_with_transaction(txn, subspace, id),
			txn.get_key(&selector, false),
		);
		if crate::propagate!(process).is_none() {
			return Ok(ControlFlow::Break(None));
		}
		let key = crate::retry!(key);
		if key.as_ref() < begin.as_slice() {
			return Ok(ControlFlow::Break(Some(0)));
		}
		let Key::Process(crate::process::Key::ProcessChild { position, .. }) =
			Self::unpack(subspace, &key)?
		else {
			return Err(tg::error!("unexpected key type"));
		};
		let count = u64::try_from(position)
			.map_err(|error| tg::error!(!error, "invalid process child position"))?
			.checked_add(1)
			.ok_or_else(|| tg::error!("invalid process child count"))?;
		Ok(ControlFlow::Break(Some(count)))
	}

	pub(crate) async fn try_get_process_children_page_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::process::Id,
		position: std::io::SeekFrom,
		length: u64,
	) -> tg::Result<ControlFlow<Option<Vec<tg::process::data::Child>>, fdb::FdbError>> {
		let (process, children) = futures::join!(
			Self::try_get_process_with_transaction(txn, subspace, id),
			Self::get_process_children_range_with_transaction(txn, subspace, id, position, length),
		);
		if crate::propagate!(process).is_none() {
			return Ok(ControlFlow::Break(None));
		}
		let children = crate::propagate!(children);

		Ok(ControlFlow::Break(Some(children)))
	}

	async fn get_process_children_range_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::process::Id,
		position: std::io::SeekFrom,
		length: u64,
	) -> tg::Result<ControlFlow<Vec<tg::process::data::Child>, fdb::FdbError>> {
		if length == 0 {
			return Ok(ControlFlow::Break(Vec::new()));
		}
		let limit = length
			.to_usize()
			.ok_or_else(|| tg::error!("the process child length is too large"))?;
		let bytes = id.to_bytes();
		let key = (Kind::ProcessChild.to_i32().unwrap(), bytes.as_ref());
		let prefix = Self::pack(subspace, &key);
		let range_subspace = Subspace::from_bytes(prefix);
		let (begin, end) = range_subspace.range();
		let position = match position {
			std::io::SeekFrom::Start(position) => position
				.to_i64()
				.ok_or_else(|| tg::error!("the process child position is too large"))?,
			std::io::SeekFrom::End(position) => {
				if position >= 0 {
					return Ok(ControlFlow::Break(Vec::new()));
				}
				let selector = fdb::KeySelector::last_less_than(end.clone());
				let result = txn.get_key(&selector, false).await;
				let key = crate::retry!(result);
				if key.as_ref() < begin.as_slice() {
					return Err(tg::error!("invalid process child position"));
				}
				let key = Self::unpack(subspace, &key)?;
				let Key::Process(crate::process::Key::ProcessChild {
					position: last_position,
					..
				}) = key
				else {
					return Err(tg::error!("unexpected key type"));
				};
				last_position
					.checked_add(1)
					.and_then(|children_length| children_length.checked_add(position))
					.filter(|position| *position >= 0)
					.ok_or_else(|| tg::error!("invalid process child position"))?
			},
			std::io::SeekFrom::Current(_) => {
				return Err(tg::error!(
					"a current process child position is not supported"
				));
			},
		};
		let begin = Self::pack(
			subspace,
			&(
				Kind::ProcessChild.to_i32().unwrap(),
				bytes.as_ref(),
				position,
			),
		);
		let range = fdb::RangeOption {
			begin: fdb::KeySelector::first_greater_or_equal(begin),
			end: fdb::KeySelector::first_greater_or_equal(end),
			limit: Some(limit),
			mode: fdb::options::StreamingMode::WantAll,
			..Default::default()
		};
		let result = txn
			.get_ranges_keyvalues(range, false)
			.try_collect::<Vec<_>>()
			.await;
		let entries = crate::retry!(result);
		let children = entries
			.iter()
			.enumerate()
			.map(|(index, entry)| {
				let key = Self::unpack(subspace, entry.key())?;
				let Key::Process(crate::process::Key::ProcessChild {
					child: child_id,
					position: child_position,
					..
				}) = key
				else {
					return Err(tg::error!("unexpected key type"));
				};
				let expected_position = position
					.checked_add(index.to_i64().unwrap())
					.ok_or_else(|| tg::error!("invalid process child position"))?;
				if child_position != expected_position {
					return Err(tg::error!("the process child position is invalid"));
				}
				let child: tg::process::data::Child = tangram_serialize::from_slice(entry.value())
					.map_err(|error| {
						tg::error!(!error, "failed to deserialize the process child")
					})?;
				if child.process.node != child_id {
					return Err(tg::error!("the process child value does not match its key"));
				}

				Ok(child)
			})
			.collect::<tg::Result<Vec<_>>>()?;

		Ok(ControlFlow::Break(children))
	}

	pub(crate) async fn get_process_parents_page_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::process::Id,
		after: Option<&[u8]>,
		limit: usize,
	) -> tg::Result<ControlFlow<crate::page::Page<tg::process::Id>, fdb::FdbError>> {
		let bytes = id.to_bytes();
		let prefix = Self::pack(
			subspace,
			&(Kind::ChildProcess.to_i32().unwrap(), bytes.as_ref()),
		);
		let (entries, cursor) = crate::propagate!(
			Self::get_entry_page_with_transaction(txn, subspace, &prefix, after, limit).await
		);
		let items = entries
			.into_iter()
			.map(|(key, _)| {
				let Key::Process(crate::process::Key::ChildProcess { parent, .. }) = key else {
					return Err(tg::error!("unexpected key type"));
				};
				Ok(parent)
			})
			.collect::<tg::Result<Vec<_>>>()?;

		Ok(ControlFlow::Break((items, cursor)))
	}

	pub(crate) async fn get_process_objects_page_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::process::Id,
		kind: Option<tangram_index::process::object::Kind>,
		after: Option<&[u8]>,
		limit: usize,
	) -> tg::Result<
		ControlFlow<
			crate::page::Page<(tg::object::Id, tangram_index::process::object::Kind)>,
			fdb::FdbError,
		>,
	> {
		let bytes = id.to_bytes();
		let prefix = match kind {
			Some(kind) => Self::pack(
				subspace,
				&(
					Kind::ProcessObject.to_i32().unwrap(),
					bytes.as_ref(),
					kind.to_i32().unwrap(),
				),
			),
			None => Self::pack(
				subspace,
				&(Kind::ProcessObject.to_i32().unwrap(), bytes.as_ref()),
			),
		};
		let (entries, cursor) = crate::propagate!(
			Self::get_entry_page_with_transaction(txn, subspace, &prefix, after, limit).await
		);
		let items = entries
			.into_iter()
			.map(|(key, _)| {
				let Key::Process(crate::process::Key::ProcessObject { kind, object, .. }) = key
				else {
					return Err(tg::error!("unexpected key type"));
				};
				Ok((object, kind))
			})
			.collect::<tg::Result<Vec<_>>>()?;

		Ok(ControlFlow::Break((items, cursor)))
	}

	pub(crate) async fn try_get_process_children_and_objects_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::process::Id,
	) -> tg::Result<ControlFlow<Option<tangram_index::process::NodeChildren>, fdb::FdbError>> {
		// Read the process, its children, and its objects.
		let bytes = id.to_bytes();
		let key = (Kind::ProcessChild.to_i32().unwrap(), bytes.as_ref());
		let prefix = Self::pack(subspace, &key);
		let range = fdb::RangeOption {
			mode: fdb::options::StreamingMode::WantAll,
			..fdb::RangeOption::from(&Subspace::from_bytes(prefix))
		};
		let (process, entries, objects) = futures::join!(
			Self::try_get_process_with_transaction(txn, subspace, id),
			txn.get_ranges_keyvalues(range, false)
				.try_collect::<Vec<_>>(),
			crate::page::collect(|after| async move {
				Self::get_process_objects_page_with_transaction(
					txn,
					subspace,
					id,
					None,
					after.as_deref(),
					crate::page::PAGE_SIZE,
				)
				.await
			}),
		);
		let Some(process) = crate::propagate!(process) else {
			return Ok(ControlFlow::Break(None));
		};
		let entries = crate::retry!(entries);

		// Collect the children.
		let mut children = BTreeMap::new();
		for entry in &entries {
			let key = Self::unpack(subspace, entry.key())?;
			let Key::Process(crate::process::Key::ProcessChild {
				child: child_id, ..
			}) = key
			else {
				return Err(tg::error!("unexpected key type"));
			};
			let child: tg::process::data::Child = tangram_serialize::from_slice(entry.value())
				.map_err(|error| tg::error!(!error, "failed to deserialize the process child"))?;
			if child.process.node != child_id {
				return Err(tg::error!("the process child value does not match its key"));
			}
			let child: tg::Referent<tg::Id> = child.process.map(Into::into);
			children
				.entry(child.node.clone())
				.and_modify(|existing: &mut tg::Referent<tg::Id>| {
					if existing.options.location.is_none() {
						existing
							.options
							.location
							.clone_from(&child.options.location);
					}
					existing.options.inherit(&child.options);
				})
				.or_insert(child);
		}

		let objects = crate::propagate!(objects);
		for (object, _) in objects {
			let id: tg::Id = object.into();
			children
				.entry(id.clone())
				.or_insert_with(|| tg::Referent::with_node(id));
		}

		let complete = process.set.complete();
		let nodes = children.into_values().collect();
		let output = tangram_index::process::NodeChildren { complete, nodes };

		Ok(ControlFlow::Break(Some(output)))
	}
}
