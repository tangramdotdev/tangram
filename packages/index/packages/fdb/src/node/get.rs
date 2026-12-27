use {
	crate::{Index, Key},
	foundationdb as fdb,
	foundationdb_tuple::Subspace,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
};

impl Index {
	pub async fn contains_ids(&self, ids: &[tg::Id]) -> tg::Result<Vec<bool>> {
		if ids.is_empty() {
			return Ok(vec![]);
		}
		let request = tangram_index::read::Request::ContainsIds {
			ids: ids.to_owned(),
		};
		let response = self.send_read_request(request).await?;
		let tangram_index::read::Response::ContainsIds(output) = response else {
			return Err(tg::error!("unexpected read response"));
		};

		Ok(output)
	}

	pub(crate) async fn contains_ids_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		ids: &[tg::Id],
	) -> tg::Result<ControlFlow<Vec<bool>, fdb::FdbError>> {
		let ids = {
			let result = futures::future::try_join_all(
				ids.iter()
					.map(|id| Self::try_resolve_id_with_transaction(txn, subspace, id)),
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
		let output = ids.into_iter().map(|id| id.is_some()).collect();

		Ok(ControlFlow::Break(output))
	}

	pub async fn try_get_ids_for_specifiers(
		&self,
		specifiers: &[tg::Specifier],
	) -> tg::Result<Vec<Option<tg::Id>>> {
		if specifiers.is_empty() {
			return Ok(vec![]);
		}
		let request = tangram_index::read::Request::TryGetIdsForSpecifiers {
			specifiers: specifiers.to_owned(),
		};
		let response = self.send_read_request(request).await?;
		let tangram_index::read::Response::TryGetIdsForSpecifiers(output) = response else {
			return Err(tg::error!("unexpected read response"));
		};

		Ok(output)
	}

	pub(crate) async fn try_get_ids_for_specifiers_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		specifiers: &[tg::Specifier],
	) -> tg::Result<ControlFlow<Vec<Option<tg::Id>>, fdb::FdbError>> {
		let ids = {
			let result =
				futures::future::try_join_all(specifiers.iter().map(|specifier| {
					Self::try_get_node_with_transaction(txn, subspace, specifier)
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

		Ok(ControlFlow::Break(ids))
	}

	pub async fn try_get_specifiers_for_ids(
		&self,
		ids: &[tg::Id],
	) -> tg::Result<Vec<Option<tg::Specifier>>> {
		if ids.is_empty() {
			return Ok(vec![]);
		}
		let request = tangram_index::read::Request::TryGetSpecifiersForIds {
			ids: ids.to_owned(),
		};
		let response = self.send_read_request(request).await?;
		let tangram_index::read::Response::TryGetSpecifiersForIds(output) = response else {
			return Err(tg::error!("unexpected read response"));
		};

		Ok(output)
	}

	pub(crate) async fn try_get_specifiers_for_ids_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		ids: &[tg::Id],
	) -> tg::Result<ControlFlow<Vec<Option<tg::Specifier>>, fdb::FdbError>> {
		let specifiers = {
			let result = futures::future::try_join_all(ids.iter().map(|id| async move {
				let specifier = match id.kind() {
					tg::id::Kind::Group => crate::propagate!(
						Self::try_get_group_with_transaction(
							txn,
							subspace,
							&id.clone().try_into()?,
						)
						.await
					)
					.map(|group| group.specifier),
					tg::id::Kind::Organization => crate::propagate!(
						Self::try_get_organization_with_transaction(
							txn,
							subspace,
							&id.clone().try_into()?,
						)
						.await
					)
					.map(|organization| organization.specifier),
					tg::id::Kind::Secret => crate::propagate!(
						Self::try_get_secret_with_transaction(
							txn,
							subspace,
							&id.clone().try_into()?,
						)
						.await
					)
					.map(|secret| secret.specifier),
					tg::id::Kind::Tag => crate::propagate!(
						Self::try_get_tag_with_transaction(txn, subspace, &id.clone().try_into()?,)
							.await
					)
					.map(|tag| tag.specifier),
					tg::id::Kind::User => crate::propagate!(
						Self::try_get_user_with_transaction(
							txn,
							subspace,
							&id.clone().try_into()?,
						)
						.await
					)
					.map(|user| user.specifier),
					_ => None,
				};

				Ok::<_, tg::Error>(ControlFlow::Break(specifier))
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

		Ok(ControlFlow::Break(specifiers))
	}

	pub(crate) async fn try_resolve_id_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::Id,
	) -> tg::Result<ControlFlow<Option<tg::Id>, fdb::FdbError>> {
		let key = match id.kind {
			tg::id::Kind::User => Key::User(crate::user::Key::User(id.clone().try_into()?)),
			tg::id::Kind::Group => Key::Group(crate::group::Key::Group(id.clone().try_into()?)),
			tg::id::Kind::Organization => Key::Organization(
				crate::organization::Key::Organization(id.clone().try_into()?),
			),
			tg::id::Kind::Secret => Key::Secret(crate::secret::Key::Secret(id.clone().try_into()?)),
			tg::id::Kind::Tag => Key::Tag(crate::tag::Key::Tag(id.clone().try_into()?)),
			tg::id::Kind::Process => {
				Key::Process(crate::process::Key::Process(id.clone().try_into()?))
			},
			tg::id::Kind::Sandbox => {
				Key::Sandbox(crate::sandbox::Key::Sandbox(id.clone().try_into()?))
			},
			_ => {
				let Ok(object) = tg::object::Id::try_from(id.clone()) else {
					return Ok(ControlFlow::Break(None));
				};
				Key::Object(crate::object::Key::Object(object))
			},
		};
		let key = Self::pack(subspace, &key);
		let result = txn.get(&key, false).await;
		let value = crate::retry!(result);
		let id = value.map(|_| id.clone());

		Ok(ControlFlow::Break(id))
	}

	pub(crate) async fn ancestor_nodes_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::Id,
	) -> tg::Result<ControlFlow<Vec<tangram_index::list::Node>, fdb::FdbError>> {
		let mut nodes = Vec::new();
		let mut current = Some(id.clone());
		while let Some(id) = current {
			match id.kind {
				tg::id::Kind::Tag => {
					let Some(tag) = crate::propagate!(
						Self::try_get_tag_with_transaction(txn, subspace, &id.clone().try_into()?,)
							.await
					) else {
						break;
					};
					current = tag.parent;
					nodes.push(tangram_index::list::Node {
						id,
						parent: current.clone(),
						specifier: tag.specifier,
					});
				},
				tg::id::Kind::Secret => {
					let Some(secret) = crate::propagate!(
						Self::try_get_secret_with_transaction(
							txn,
							subspace,
							&id.clone().try_into()?,
						)
						.await
					) else {
						break;
					};
					current = secret.parent;
					nodes.push(tangram_index::list::Node {
						id,
						parent: current.clone(),
						specifier: secret.specifier,
					});
				},
				tg::id::Kind::Group => {
					let Some(group) = crate::propagate!(
						Self::try_get_group_with_transaction(
							txn,
							subspace,
							&id.clone().try_into()?,
						)
						.await
					) else {
						break;
					};
					current = group.parent;
					nodes.push(tangram_index::list::Node {
						id,
						parent: current.clone(),
						specifier: group.specifier,
					});
				},
				tg::id::Kind::User | tg::id::Kind::Organization => {
					let specifiers = crate::propagate!(
						Self::try_get_specifiers_for_ids_with_transaction(
							txn,
							subspace,
							std::slice::from_ref(&id)
						)
						.await
					);
					if let Some(specifier) = specifiers.into_iter().next().flatten() {
						nodes.push(tangram_index::list::Node {
							id,
							parent: None,
							specifier,
						});
					}
					current = None;
				},
				_ => break,
			}
		}
		Ok(ControlFlow::Break(nodes))
	}

	pub(crate) async fn try_get_node_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		specifier: &tg::Specifier,
	) -> tg::Result<ControlFlow<Option<tg::Id>, fdb::FdbError>> {
		let key = Key::Node(crate::node::Key::Node(specifier.clone()));
		let key = Self::pack(subspace, &key);
		let result = txn.get(&key, false).await;
		let bytes = crate::retry!(result);
		let Some(bytes) = bytes else {
			return Ok(ControlFlow::Break(None));
		};
		let id = tg::Id::from_slice(&bytes)
			.map_err(|error| tg::error!(!error, "failed to deserialize the node id"))?;
		Ok(ControlFlow::Break(Some(id)))
	}
}
