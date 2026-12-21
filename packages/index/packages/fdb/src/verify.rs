use {
	crate::{Index, Key, Kind},
	foundationdb as fdb,
	foundationdb_tuple::Subspace,
	futures::TryStreamExt as _,
	num_traits::ToPrimitive as _,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
	tangram_index_verify::{
		Batch,
		facts::{self, Output, Request},
	},
};

impl Index {
	pub async fn read_verification_facts(&self, requests: Vec<Request>) -> tg::Result<Vec<Output>> {
		let request = tangram_index::read::Request::VerificationFacts(requests);
		let response = self.send_read_request(request).await?;
		let tangram_index::read::Response::VerificationFacts(output) = response else {
			return Err(tg::error!("unexpected read response"));
		};

		Ok(output)
	}

	pub async fn verify_batch(
		&self,
		args: &[tangram_index::verify::Arg],
		config: tangram_index::verify::Config,
		principal: &tg::Principal,
	) -> tg::Result<Vec<tangram_index::verify::Output>> {
		let args = args
			.iter()
			.cloned()
			.map(|arg| (principal.clone(), arg))
			.collect();
		self.verify_batch_with_principals(args, config).await
	}

	pub async fn verify_batch_with_principals(
		&self,
		args: Vec<(tg::Principal, tangram_index::verify::Arg)>,
		config: tangram_index::verify::Config,
	) -> tg::Result<Vec<tangram_index::verify::Output>> {
		let request = tangram_index::read::Request::VerifyBatch { args, config };
		let response = self.send_read_request(request).await?;
		let tangram_index::read::Response::VerifyBatch(output) = response else {
			return Err(tg::error!("unexpected read response"));
		};

		Ok(output)
	}

	pub(crate) async fn verify_batch_with_transaction(
		cache: facts::Cache<fdb::FdbError>,
		concurrency: usize,
		txn: &fdb::Transaction,
		subspace: &Subspace,
		batch: &mut Batch,
	) -> tg::Result<ControlFlow<Vec<tangram_index::verify::Output>, fdb::FdbError>> {
		let concurrency = concurrency.max(1);
		let (client, receiver) = facts::channel_with_cache(concurrency, cache);
		let verify = batch.run(client);
		let provide = facts::serve(receiver, concurrency, |request| async move {
			Self::execute_verification_fact_with_transaction(txn, subspace, &request).await
		});
		let (outcome, ()) = futures::future::join(verify, provide).await;

		outcome
	}

	pub(crate) async fn execute_verification_fact_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		request: &Request,
	) -> tg::Result<ControlFlow<Output, fdb::FdbError>> {
		let output = match request {
			Request::Group { group } => {
				let group = crate::propagate!(
					Self::try_get_group_with_transaction(txn, subspace, group).await
				);

				Output::Group(group)
			},
			Request::GroupMembers {
				after,
				group,
				limit,
			} => {
				let group = tg::Id::from(group.clone()).to_bytes();
				let prefix = Self::pack(
					subspace,
					&(Kind::GroupMember.to_i32().unwrap(), group.as_ref()),
				);
				let (keys, next) = crate::propagate!(
					Self::get_verification_key_page_with_transaction(
						txn,
						subspace,
						&prefix,
						after.as_deref(),
						*limit,
					)
					.await
				);
				let ids = keys
					.into_iter()
					.map(|key| {
						let Key::Group(crate::group::Key::GroupMember { member, .. }) = key else {
							return Err(tg::error!("unexpected key type"));
						};

						Ok(tg::Id::from(member))
					})
					.collect::<tg::Result<Vec<_>>>()?;

				Output::Ids { ids, next }
			},
			Request::Id { id } => {
				let mut resolved = crate::propagate!(
					Self::try_resolve_id_with_transaction(txn, subspace, id).await
				);
				// A parent or sandbox can reference a process whose record is stored elsewhere.
				if resolved.is_none()
					&& (id.kind() == tg::id::Kind::Process
						|| tg::object::Id::try_from(id.clone()).is_ok())
				{
					let kinds = if id.kind() == tg::id::Kind::Process {
						&[
							crate::Kind::ChildProcess,
							crate::Kind::ProcessSandbox,
							crate::Kind::Delegation,
							crate::Kind::ResourcePermission,
						][..]
					} else {
						&[
							crate::Kind::ObjectProcess,
							crate::Kind::ChildObject,
							crate::Kind::Delegation,
							crate::Kind::ResourcePermission,
						][..]
					};
					for kind in kinds {
						let prefix =
							Self::pack(subspace, &(kind.to_i32().unwrap(), id.to_bytes().as_ref()));
						let (keys, _) = crate::propagate!(
							Self::get_verification_key_page_with_transaction(
								txn, subspace, &prefix, None, 1
							)
							.await
						);
						if !keys.is_empty() {
							resolved = Some(id.clone());
							break;
						}
					}
				}

				Output::Id(resolved)
			},
			Request::MemberGroups {
				after,
				limit,
				member,
			} => {
				let member = member.to_bytes();
				let prefix = Self::pack(
					subspace,
					&(Kind::MemberGroup.to_i32().unwrap(), member.as_ref()),
				);
				let (keys, next) = crate::propagate!(
					Self::get_verification_key_page_with_transaction(
						txn,
						subspace,
						&prefix,
						after.as_deref(),
						*limit,
					)
					.await
				);
				let groups = keys
					.into_iter()
					.map(|key| {
						let Key::Group(crate::group::Key::MemberGroup { group, .. }) = key else {
							return Err(tg::error!("unexpected key type"));
						};

						Ok(group)
					})
					.collect::<tg::Result<Vec<_>>>()?;

				Output::MemberGroups { groups, next }
			},
			Request::MemberOrganizations {
				after,
				limit,
				member,
			} => {
				let member = member.to_bytes();
				let prefix = Self::pack(
					subspace,
					&(Kind::MemberOrganization.to_i32().unwrap(), member.as_ref()),
				);
				let (keys, next) = crate::propagate!(
					Self::get_verification_key_page_with_transaction(
						txn,
						subspace,
						&prefix,
						after.as_deref(),
						*limit,
					)
					.await
				);
				let organizations = keys
					.into_iter()
					.map(|key| {
						let Key::Organization(crate::organization::Key::MemberOrganization {
							organization,
							..
						}) = key
						else {
							return Err(tg::error!("unexpected key type"));
						};

						Ok(organization)
					})
					.collect::<tg::Result<Vec<_>>>()?;

				Output::MemberOrganizations {
					next,
					organizations,
				}
			},
			Request::ObjectChild { child, parent } => {
				let key = Key::Object(crate::object::Key::ObjectChild {
					child: child.clone(),
					object: parent.clone(),
				});
				let key = Self::pack(subspace, &key);
				let result = txn.get(&key, false).await;
				let value = crate::retry!(result);

				Output::Bool(value.is_some())
			},
			Request::ObjectIndexed { object } => {
				let key = Key::Object(crate::object::Key::Object(object.clone()));
				let key = Self::pack(subspace, &key);
				let result = txn.get(&key, false).await;
				let value = crate::retry!(result);
				Output::Bool(value.is_some())
			},
			Request::ObjectChildren {
				after,
				limit,
				object,
			} => {
				let object = object.to_bytes();
				let prefix = Self::pack(
					subspace,
					&(Kind::ObjectChild.to_i32().unwrap(), object.as_ref()),
				);
				let (keys, next) = crate::propagate!(
					Self::get_verification_key_page_with_transaction(
						txn,
						subspace,
						&prefix,
						after.as_deref(),
						*limit,
					)
					.await
				);
				let ids = keys
					.into_iter()
					.map(|key| {
						let Key::Object(crate::object::Key::ObjectChild { child, .. }) = key else {
							return Err(tg::error!("unexpected key type"));
						};

						Ok(tg::Id::from(child))
					})
					.collect::<tg::Result<Vec<_>>>()?;

				Output::Ids { ids, next }
			},
			Request::ObjectParents {
				after,
				limit,
				object,
			} => {
				let object = object.to_bytes();
				let prefix = Self::pack(
					subspace,
					&(Kind::ChildObject.to_i32().unwrap(), object.as_ref()),
				);
				let (keys, next) = crate::propagate!(
					Self::get_verification_key_page_with_transaction(
						txn,
						subspace,
						&prefix,
						after.as_deref(),
						*limit,
					)
					.await
				);
				let ids = keys
					.into_iter()
					.map(|key| {
						let Key::Object(crate::object::Key::ChildObject { object, .. }) = key
						else {
							return Err(tg::error!("unexpected key type"));
						};

						Ok(tg::Id::from(object))
					})
					.collect::<tg::Result<Vec<_>>>()?;

				Output::Ids { ids, next }
			},
			Request::ObjectProcesses {
				after,
				limit,
				object,
			} => {
				let object = object.to_bytes();
				let prefix = Self::pack(
					subspace,
					&(Kind::ObjectProcess.to_i32().unwrap(), object.as_ref()),
				);
				let (entries, next) = crate::propagate!(
					Self::get_verification_entry_page_with_transaction(
						txn,
						subspace,
						&prefix,
						after.as_deref(),
						*limit,
					)
					.await
				);
				let processes = entries
					.into_iter()
					.map(|(key, _)| {
						let Key::Object(crate::object::Key::ObjectProcess {
							kind, process, ..
						}) = key
						else {
							return Err(tg::error!("unexpected key type"));
						};

						Ok((process, kind))
					})
					.collect::<tg::Result<Vec<_>>>()?;

				Output::ObjectProcesses { next, processes }
			},
			Request::OrganizationMembers {
				after,
				limit,
				organization,
			} => {
				let organization = tg::Id::from(organization.clone()).to_bytes();
				let prefix = Self::pack(
					subspace,
					&(
						Kind::OrganizationMember.to_i32().unwrap(),
						organization.as_ref(),
					),
				);
				let (keys, next) = crate::propagate!(
					Self::get_verification_key_page_with_transaction(
						txn,
						subspace,
						&prefix,
						after.as_deref(),
						*limit,
					)
					.await
				);
				let ids = keys
					.into_iter()
					.map(|key| {
						let Key::Organization(crate::organization::Key::OrganizationMember {
							member,
							..
						}) = key
						else {
							return Err(tg::error!("unexpected key type"));
						};

						Ok(tg::Id::from(member))
					})
					.collect::<tg::Result<Vec<_>>>()?;

				Output::Ids { ids, next }
			},
			Request::CreatorProcesses {
				after,
				limit,
				creator,
			} => {
				let prefix = Self::pack(
					subspace,
					&(Kind::CreatorProcess.to_i32().unwrap(), creator.to_string()),
				);
				let (keys, next) = crate::propagate!(
					Self::get_verification_key_page_with_transaction(
						txn,
						subspace,
						&prefix,
						after.as_deref(),
						*limit,
					)
					.await
				);
				let ids = keys
					.into_iter()
					.map(|key| {
						let Key::Process(crate::process::Key::CreatorProcess { process, .. }) = key
						else {
							return Err(tg::error!("unexpected key type"));
						};

						Ok(tg::Id::from(process))
					})
					.collect::<tg::Result<Vec<_>>>()?;

				Output::Ids { ids, next }
			},
			Request::CreatorSandboxes {
				after,
				limit,
				creator,
			} => {
				let prefix = Self::pack(
					subspace,
					&(Kind::CreatorSandbox.to_i32().unwrap(), creator.to_string()),
				);
				let (keys, next) = crate::propagate!(
					Self::get_verification_key_page_with_transaction(
						txn,
						subspace,
						&prefix,
						after.as_deref(),
						*limit,
					)
					.await
				);
				let ids = keys
					.into_iter()
					.map(|key| {
						let Key::Sandbox(crate::sandbox::Key::CreatorSandbox { sandbox, .. }) = key
						else {
							return Err(tg::error!("unexpected key type"));
						};

						Ok(tg::Id::from(sandbox))
					})
					.collect::<tg::Result<Vec<_>>>()?;

				Output::Ids { ids, next }
			},
			Request::OwnerProcesses {
				after,
				limit,
				owner,
			} => {
				let prefix = Self::pack(
					subspace,
					&(Kind::OwnerProcess.to_i32().unwrap(), owner.to_string()),
				);
				let (keys, next) = crate::propagate!(
					Self::get_verification_key_page_with_transaction(
						txn,
						subspace,
						&prefix,
						after.as_deref(),
						*limit,
					)
					.await
				);
				let ids = keys
					.into_iter()
					.map(|key| {
						let Key::Process(crate::process::Key::OwnerProcess { process, .. }) = key
						else {
							return Err(tg::error!("unexpected key type"));
						};

						Ok(tg::Id::from(process))
					})
					.collect::<tg::Result<Vec<_>>>()?;

				Output::Ids { ids, next }
			},
			Request::OwnerSandboxes {
				after,
				limit,
				owner,
			} => {
				let prefix = Self::pack(
					subspace,
					&(Kind::OwnerSandbox.to_i32().unwrap(), owner.to_string()),
				);
				let (keys, next) = crate::propagate!(
					Self::get_verification_key_page_with_transaction(
						txn,
						subspace,
						&prefix,
						after.as_deref(),
						*limit,
					)
					.await
				);
				let ids = keys
					.into_iter()
					.map(|key| {
						let Key::Sandbox(crate::sandbox::Key::OwnerSandbox { sandbox, .. }) = key
						else {
							return Err(tg::error!("unexpected key type"));
						};

						Ok(tg::Id::from(sandbox))
					})
					.collect::<tg::Result<Vec<_>>>()?;

				Output::Ids { ids, next }
			},
			Request::Process { process } => {
				let process = crate::propagate!(
					Self::try_get_process_with_transaction(txn, subspace, process).await
				);

				Output::Process(process)
			},
			Request::ProcessChild { child, parent } => {
				let key = Key::Process(crate::process::Key::ChildProcess {
					child: child.clone(),
					parent: parent.clone(),
				});
				let key = Self::pack(subspace, &key);
				let result = txn.get(&key, false).await;
				let value = crate::retry!(result);

				Output::Bool(value.is_some())
			},
			Request::ProcessChildren {
				after,
				limit,
				process,
			} => {
				let process = process.to_bytes();
				let prefix = Self::pack(
					subspace,
					&(Kind::ProcessChild.to_i32().unwrap(), process.as_ref()),
				);
				let (keys, next) = crate::propagate!(
					Self::get_verification_key_page_with_transaction(
						txn,
						subspace,
						&prefix,
						after.as_deref(),
						*limit,
					)
					.await
				);
				let ids = keys
					.into_iter()
					.map(|key| {
						let Key::Process(crate::process::Key::ProcessChild { child, .. }) = key
						else {
							return Err(tg::error!("unexpected key type"));
						};

						Ok(tg::Id::from(child))
					})
					.collect::<tg::Result<Vec<_>>>()?;

				Output::Ids { ids, next }
			},
			Request::ProcessObject { object, process } => {
				let entries = [
					tangram_index::process::object::Kind::Command,
					tangram_index::process::object::Kind::Error,
					tangram_index::process::object::Kind::Log,
					tangram_index::process::object::Kind::Output,
				]
				.map(|kind| {
					let key = Key::Process(crate::process::Key::ProcessObject {
						kind,
						object: object.clone(),
						process: process.clone(),
					});
					let key = Self::pack(subspace, &key);
					(kind, key)
				});
				let results =
					futures::future::join_all(entries.iter().map(|(_, key)| txn.get(key, false)))
						.await;
				let mut kinds = Vec::new();
				for ((kind, _), result) in entries.into_iter().zip(results) {
					let value = crate::retry!(result);
					if value.is_some() {
						kinds.push(kind);
					}
				}

				Output::ProcessObjectKinds(kinds)
			},
			Request::ProcessObjectPermission {
				object,
				permission,
				process,
			} => {
				let value = {
					let permission = tg::authorization::Permission::Object(*permission);
					let resource = object.clone().into();
					let subject = tg::authorization::Subject::Process(process.clone());
					let permission = crate::propagate!(
						Self::get_verification_permission_with_transaction(
							txn, subspace, permission, &resource, &subject
						)
						.await
					);
					permission.is_some_and(|permission| permission.direct)
				};
				Output::Bool(value)
			},
			Request::ProcessObjects {
				after,
				limit,
				process,
			} => {
				let process = process.to_bytes();
				let prefix = Self::pack(
					subspace,
					&(Kind::ProcessObject.to_i32().unwrap(), process.as_ref()),
				);
				let (keys, next) = crate::propagate!(
					Self::get_verification_key_page_with_transaction(
						txn,
						subspace,
						&prefix,
						after.as_deref(),
						*limit,
					)
					.await
				);
				let objects = keys
					.into_iter()
					.map(|key| {
						let Key::Process(crate::process::Key::ProcessObject {
							kind, object, ..
						}) = key
						else {
							return Err(tg::error!("unexpected key type"));
						};

						Ok((object, kind))
					})
					.collect::<tg::Result<Vec<_>>>()?;

				Output::ProcessObjects { next, objects }
			},
			Request::ProcessParents {
				after,
				limit,
				process,
			} => {
				let process = process.to_bytes();
				let prefix = Self::pack(
					subspace,
					&(Kind::ChildProcess.to_i32().unwrap(), process.as_ref()),
				);
				let (keys, next) = crate::propagate!(
					Self::get_verification_key_page_with_transaction(
						txn,
						subspace,
						&prefix,
						after.as_deref(),
						*limit,
					)
					.await
				);
				let ids = keys
					.into_iter()
					.map(|key| {
						let Key::Process(crate::process::Key::ChildProcess { parent, .. }) = key
						else {
							return Err(tg::error!("unexpected key type"));
						};

						Ok(tg::Id::from(parent))
					})
					.collect::<tg::Result<Vec<_>>>()?;

				Output::Ids { ids, next }
			},
			Request::Delegations {
				after,
				limit,
				resource,
			} => {
				let prefix = Self::pack(
					subspace,
					&(
						crate::Kind::Delegation.to_i32().unwrap(),
						resource.to_bytes().as_ref(),
					),
				);
				let (entries, next) = crate::propagate!(
					Self::get_verification_entry_page_with_transaction(
						txn,
						subspace,
						&prefix,
						after.as_deref(),
						*limit
					)
					.await
				);
				let delegations = entries
					.into_iter()
					.map(|(_, value)| {
						tangram_serialize::from_slice(&value).map_err(|error| {
							tg::error!(!error, "failed to deserialize a delegation")
						})
					})
					.collect::<tg::Result<Vec<_>>>()?;
				Output::Delegations { delegations, next }
			},
			Request::ResourcePermissions {
				after,
				limit,
				resource,
			} => {
				let resource_bytes = resource.to_bytes();
				let prefix = Self::pack(
					subspace,
					&(
						Kind::ResourcePermission.to_i32().unwrap(),
						resource_bytes.as_ref(),
					),
				);
				let (entries, next) = crate::propagate!(
					Self::get_verification_entry_page_with_transaction(
						txn,
						subspace,
						&prefix,
						after.as_deref(),
						*limit,
					)
					.await
				);
				let permissions = entries
					.into_iter()
					.map(|(key, value)| {
						let Key::Permission(crate::permission::Key::ResourcePermission {
							subject,
							..
						}) = key
						else {
							return Err(tg::error!("unexpected key type"));
						};
						let value = crate::permission::PermissionValue::deserialize(&value)?;
						let facts = value.facts(resource, &subject);

						Ok(facts)
					})
					.collect::<tg::Result<Vec<_>>>()?
					.into_iter()
					.flatten()
					.collect();

				Output::Permissions { next, permissions }
			},
			Request::SandboxPrincipals { sandbox } => {
				let principals = crate::propagate!(
					Self::try_get_sandbox_with_transaction(txn, subspace, sandbox).await
				)
				.and_then(|sandbox| sandbox.data)
				.map(|data| (data.data.creator, data.data.owner));

				Output::SandboxPrincipals(principals)
			},
			Request::Specifier { specifier } => {
				let id = crate::propagate!(
					Self::try_get_node_with_transaction(txn, subspace, specifier).await
				);

				Output::Id(id)
			},
			Request::SubjectPermissions {
				after,
				limit,
				subject,
			} => {
				let (next, permissions) = crate::propagate!(
					Self::get_verification_subject_permissions_with_transaction(
						txn,
						subspace,
						subject,
						after.as_deref(),
						*limit,
					)
					.await
				);

				Output::Permissions { next, permissions }
			},

			Request::Secret { secret } => {
				let secret = crate::propagate!(
					Self::try_get_secret_with_transaction(txn, subspace, secret).await
				);

				Output::Secret(secret)
			},
			Request::Tag { tag } => {
				let tag =
					crate::propagate!(Self::try_get_tag_with_transaction(txn, subspace, tag).await);

				Output::Tag(tag)
			},
			Request::TargetTags {
				after,
				limit,
				target,
			} => {
				let target = target.to_bytes();
				let prefix = Self::pack(
					subspace,
					&(Kind::TargetTag.to_i32().unwrap(), target.as_ref()),
				);
				let (keys, next) = crate::propagate!(
					Self::get_verification_key_page_with_transaction(
						txn,
						subspace,
						&prefix,
						after.as_deref(),
						*limit,
					)
					.await
				);
				let tags = keys
					.into_iter()
					.map(|key| {
						let Key::Tag(crate::tag::Key::TargetTag { tag, .. }) = key else {
							return Err(tg::error!("unexpected key type"));
						};

						Ok(tag)
					})
					.collect::<tg::Result<Vec<_>>>()?;

				Output::Tags { next, tags }
			},
		};

		Ok(ControlFlow::Break(output))
	}

	async fn get_verification_permission_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		permission: tg::authorization::Permission,
		resource: &tg::Id,
		subject: &tg::authorization::Subject,
	) -> tg::Result<ControlFlow<Option<tangram_index::permission::Fact>, fdb::FdbError>> {
		let key = Key::Permission(crate::permission::Key::ResourcePermission {
			resource: resource.clone(),
			subject: subject.clone(),
		});
		let key = Self::pack(subspace, &key);
		let result = txn.get(&key, false).await;
		let value = crate::retry!(result);
		let value = value
			.as_deref()
			.map(crate::permission::PermissionValue::deserialize)
			.transpose()?;
		let permission = value.and_then(|value| {
			let sources = value.permissions.get(&permission)?;
			let fact = sources.fact(permission, resource, subject);
			Some(fact)
		});

		Ok(ControlFlow::Break(permission))
	}

	async fn get_verification_key_page_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		prefix: &[u8],
		after: Option<&[u8]>,
		limit: usize,
	) -> tg::Result<ControlFlow<(Vec<crate::Key>, Option<Vec<u8>>), fdb::FdbError>> {
		let (entries, next) = crate::propagate!(
			Self::get_verification_entry_page_with_transaction(
				txn, subspace, prefix, after, limit,
			)
			.await
		);
		let keys = entries.into_iter().map(|(key, _)| key).collect();

		Ok(ControlFlow::Break((keys, next)))
	}

	async fn get_verification_entry_page_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		prefix: &[u8],
		after: Option<&[u8]>,
		limit: usize,
	) -> tg::Result<ControlFlow<(Vec<(crate::Key, Vec<u8>)>, Option<Vec<u8>>), fdb::FdbError>> {
		let range_subspace = Subspace::from_bytes(prefix.to_vec());
		let mut range = fdb::RangeOption {
			limit: Some(limit),
			mode: fdb::options::StreamingMode::WantAll,
			..fdb::RangeOption::from(&range_subspace)
		};
		if let Some(after) = after {
			let mut begin = after.to_vec();
			begin.push(0);
			range.begin = fdb::KeySelector::first_greater_or_equal(begin);
		}
		let result = txn
			.get_ranges_keyvalues(range, false)
			.try_collect::<Vec<_>>()
			.await;
		let entries = crate::retry!(result);
		let after = (entries.len() == limit)
			.then(|| entries.last().map(|entry| entry.key().to_vec()))
			.flatten();
		let entries = entries
			.iter()
			.map(|entry| {
				let key = Self::unpack(subspace, entry.key())?;
				let value = entry.value().to_vec();

				Ok((key, value))
			})
			.collect::<tg::Result<Vec<_>>>()?;

		Ok(ControlFlow::Break((entries, after)))
	}

	async fn get_verification_subject_permissions_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		subject: &tg::authorization::Subject,
		after: Option<&[u8]>,
		limit: usize,
	) -> tg::Result<
		ControlFlow<(Option<Vec<u8>>, Vec<tangram_index::permission::Fact>), fdb::FdbError>,
	> {
		let prefix = Self::pack(
			subspace,
			&(
				Kind::SubjectPermission.to_i32().unwrap(),
				subject.to_string(),
			),
		);
		let (entries, next) = crate::propagate!(
			Self::get_verification_entry_page_with_transaction(
				txn, subspace, &prefix, after, limit,
			)
			.await
		);
		let permissions = entries
			.into_iter()
			.map(|(key, value)| {
				let Key::Permission(crate::permission::Key::SubjectPermission {
					resource,
					subject,
				}) = key
				else {
					return Err(tg::error!("unexpected key type"));
				};
				let value = crate::permission::PermissionValue::deserialize(&value)?;
				let facts = value.facts(&resource, &subject);

				Ok(facts)
			})
			.collect::<tg::Result<Vec<_>>>()?
			.into_iter()
			.flatten()
			.collect();

		Ok(ControlFlow::Break((next, permissions)))
	}
}
