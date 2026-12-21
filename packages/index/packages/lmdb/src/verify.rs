use {
	crate::{Db, Index},
	foundationdb_tuple as fdbt, heed as lmdb,
	num_traits::ToPrimitive as _,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
	tangram_index_verify::{
		Batch,
		facts::{self, Output, Request},
	},
};

#[cfg(test)]
mod tests;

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

	pub(crate) fn verify_batch_with_transaction(
		cache: facts::Cache<!>,
		config: tangram_index::verify::Config,
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RoTxn<'_>,
		args: Vec<(tg::Principal, tangram_index::verify::Arg)>,
	) -> tg::Result<Vec<tangram_index::verify::Output>> {
		let (client, receiver) = facts::channel_with_cache(1, cache);
		let mut batch = Batch::with_principals(args, config)?;
		let verify = batch.run(client);
		let provide = facts::serve(receiver, 1, |request| async move {
			Self::execute_verification_fact_with_transaction(db, subspace, transaction, &request)
				.map(ControlFlow::Break)
		});
		let (outcome, ()) = futures::executor::block_on(futures::future::join(verify, provide));
		let outcome = match outcome? {
			ControlFlow::Break(outcome) => outcome,
			ControlFlow::Continue(error) => match error {},
		};

		Ok(outcome)
	}

	pub(crate) fn execute_verification_fact_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RoTxn<'_>,
		request: &Request,
	) -> tg::Result<Output> {
		let output = match request {
			Request::Group { group } => {
				let group = Self::try_get_group_with_transaction(db, subspace, transaction, group)?;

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
					&(crate::Kind::GroupMember.to_i32().unwrap(), group.as_ref()),
				);
				let (keys, next) = Self::get_verification_key_page_with_transaction(
					db,
					subspace,
					transaction,
					&prefix,
					after.as_deref(),
					*limit,
				)?;
				let ids = keys
					.into_iter()
					.map(|key| {
						let crate::Key::Group(crate::group::Key::GroupMember { member, .. }) = key
						else {
							return Err(tg::error!("unexpected key type"));
						};

						Ok(tg::Id::from(member))
					})
					.collect::<tg::Result<Vec<_>>>()?;

				Output::Ids { ids, next }
			},
			Request::Id { id } => {
				let mut resolved =
					Self::try_resolve_id_with_transaction(db, subspace, transaction, id)?;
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
						let (keys, _) = Self::get_verification_key_page_with_transaction(
							db,
							subspace,
							transaction,
							&prefix,
							None,
							1,
						)?;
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
					&(crate::Kind::MemberGroup.to_i32().unwrap(), member.as_ref()),
				);
				let (keys, next) = Self::get_verification_key_page_with_transaction(
					db,
					subspace,
					transaction,
					&prefix,
					after.as_deref(),
					*limit,
				)?;
				let groups = keys
					.into_iter()
					.map(|key| {
						let crate::Key::Group(crate::group::Key::MemberGroup { group, .. }) = key
						else {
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
					&(
						crate::Kind::MemberOrganization.to_i32().unwrap(),
						member.as_ref(),
					),
				);
				let (keys, next) = Self::get_verification_key_page_with_transaction(
					db,
					subspace,
					transaction,
					&prefix,
					after.as_deref(),
					*limit,
				)?;
				let organizations = keys
					.into_iter()
					.map(|key| {
						let crate::Key::Organization(
							crate::organization::Key::MemberOrganization { organization, .. },
						) = key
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
				let key = crate::Key::Object(crate::object::Key::ObjectChild {
					child: child.clone(),
					object: parent.clone(),
				});
				let key = Self::pack(subspace, &key);
				let value = db
					.get(transaction, &key)
					.map_err(|error| tg::error!(!error, "failed to get a verification fact"))?;

				Output::Bool(value.is_some())
			},
			Request::ObjectIndexed { object } => {
				let key = crate::Key::Object(crate::object::Key::Object(object.clone()));
				let key = Self::pack(subspace, &key);
				let value = db
					.get(transaction, &key)
					.map_err(|error| tg::error!(!error, "failed to get a verification fact"))?;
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
					&(crate::Kind::ObjectChild.to_i32().unwrap(), object.as_ref()),
				);
				let (keys, next) = Self::get_verification_key_page_with_transaction(
					db,
					subspace,
					transaction,
					&prefix,
					after.as_deref(),
					*limit,
				)?;
				let ids = keys
					.into_iter()
					.map(|key| {
						let crate::Key::Object(crate::object::Key::ObjectChild { child, .. }) = key
						else {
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
					&(crate::Kind::ChildObject.to_i32().unwrap(), object.as_ref()),
				);
				let (keys, next) = Self::get_verification_key_page_with_transaction(
					db,
					subspace,
					transaction,
					&prefix,
					after.as_deref(),
					*limit,
				)?;
				let ids = keys
					.into_iter()
					.map(|key| {
						let crate::Key::Object(crate::object::Key::ChildObject { object, .. }) =
							key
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
					&(
						crate::Kind::ObjectProcess.to_i32().unwrap(),
						object.as_ref(),
					),
				);
				let (entries, next) = Self::get_verification_entry_page_with_transaction(
					db,
					subspace,
					transaction,
					&prefix,
					after.as_deref(),
					*limit,
				)?;
				let processes = entries
					.into_iter()
					.map(|(key, _)| {
						let crate::Key::Object(crate::object::Key::ObjectProcess {
							kind,
							process,
							..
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
						crate::Kind::OrganizationMember.to_i32().unwrap(),
						organization.as_ref(),
					),
				);
				let (keys, next) = Self::get_verification_key_page_with_transaction(
					db,
					subspace,
					transaction,
					&prefix,
					after.as_deref(),
					*limit,
				)?;
				let ids = keys
					.into_iter()
					.map(|key| {
						let crate::Key::Organization(
							crate::organization::Key::OrganizationMember { member, .. },
						) = key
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
					&(
						crate::Kind::CreatorProcess.to_i32().unwrap(),
						creator.to_string(),
					),
				);
				let (keys, next) = Self::get_verification_key_page_with_transaction(
					db,
					subspace,
					transaction,
					&prefix,
					after.as_deref(),
					*limit,
				)?;
				let ids = keys
					.into_iter()
					.map(|key| {
						let crate::Key::Process(crate::process::Key::CreatorProcess {
							process,
							..
						}) = key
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
					&(
						crate::Kind::CreatorSandbox.to_i32().unwrap(),
						creator.to_string(),
					),
				);
				let (keys, next) = Self::get_verification_key_page_with_transaction(
					db,
					subspace,
					transaction,
					&prefix,
					after.as_deref(),
					*limit,
				)?;
				let ids = keys
					.into_iter()
					.map(|key| {
						let crate::Key::Sandbox(crate::sandbox::Key::CreatorSandbox {
							sandbox,
							..
						}) = key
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
					&(
						crate::Kind::OwnerProcess.to_i32().unwrap(),
						owner.to_string(),
					),
				);
				let (keys, next) = Self::get_verification_key_page_with_transaction(
					db,
					subspace,
					transaction,
					&prefix,
					after.as_deref(),
					*limit,
				)?;
				let ids = keys
					.into_iter()
					.map(|key| {
						let crate::Key::Process(crate::process::Key::OwnerProcess {
							process, ..
						}) = key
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
					&(
						crate::Kind::OwnerSandbox.to_i32().unwrap(),
						owner.to_string(),
					),
				);
				let (keys, next) = Self::get_verification_key_page_with_transaction(
					db,
					subspace,
					transaction,
					&prefix,
					after.as_deref(),
					*limit,
				)?;
				let ids = keys
					.into_iter()
					.map(|key| {
						let crate::Key::Sandbox(crate::sandbox::Key::OwnerSandbox {
							sandbox, ..
						}) = key
						else {
							return Err(tg::error!("unexpected key type"));
						};

						Ok(tg::Id::from(sandbox))
					})
					.collect::<tg::Result<Vec<_>>>()?;

				Output::Ids { ids, next }
			},
			Request::Process { process } => {
				let process =
					Self::try_get_process_with_transaction(db, subspace, transaction, process)?;

				Output::Process(process)
			},
			Request::ProcessChild { child, parent } => {
				let key = crate::Key::Process(crate::process::Key::ChildProcess {
					child: child.clone(),
					parent: parent.clone(),
				});
				let key = Self::pack(subspace, &key);
				let value = db
					.get(transaction, &key)
					.map_err(|error| tg::error!(!error, "failed to get a verification fact"))?;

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
					&(
						crate::Kind::ProcessChild.to_i32().unwrap(),
						process.as_ref(),
					),
				);
				let (keys, next) = Self::get_verification_key_page_with_transaction(
					db,
					subspace,
					transaction,
					&prefix,
					after.as_deref(),
					*limit,
				)?;
				let ids = keys
					.into_iter()
					.map(|key| {
						let crate::Key::Process(crate::process::Key::ProcessChild {
							child, ..
						}) = key
						else {
							return Err(tg::error!("unexpected key type"));
						};

						Ok(tg::Id::from(child))
					})
					.collect::<tg::Result<Vec<_>>>()?;

				Output::Ids { ids, next }
			},
			Request::ProcessObject { object, process } => {
				let mut kinds = Vec::new();
				for kind in [
					tangram_index::process::object::Kind::Command,
					tangram_index::process::object::Kind::Error,
					tangram_index::process::object::Kind::Log,
					tangram_index::process::object::Kind::Output,
				] {
					let key = crate::Key::Process(crate::process::Key::ProcessObject {
						kind,
						object: object.clone(),
						process: process.clone(),
					});
					let key = Self::pack(subspace, &key);
					let value = db
						.get(transaction, &key)
						.map_err(|error| tg::error!(!error, "failed to get a verification fact"))?;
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
					let permission = Self::get_verification_permission_with_transaction(
						db,
						subspace,
						transaction,
						permission,
						&resource,
						&subject,
					)?;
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
					&(
						crate::Kind::ProcessObject.to_i32().unwrap(),
						process.as_ref(),
					),
				);
				let (keys, next) = Self::get_verification_key_page_with_transaction(
					db,
					subspace,
					transaction,
					&prefix,
					after.as_deref(),
					*limit,
				)?;
				let objects = keys
					.into_iter()
					.map(|key| {
						let crate::Key::Process(crate::process::Key::ProcessObject {
							kind,
							object,
							..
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
					&(
						crate::Kind::ChildProcess.to_i32().unwrap(),
						process.as_ref(),
					),
				);
				let (keys, next) = Self::get_verification_key_page_with_transaction(
					db,
					subspace,
					transaction,
					&prefix,
					after.as_deref(),
					*limit,
				)?;
				let ids = keys
					.into_iter()
					.map(|key| {
						let crate::Key::Process(crate::process::Key::ChildProcess {
							parent, ..
						}) = key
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
				let (entries, next) = Self::get_verification_entry_page_with_transaction(
					db,
					subspace,
					transaction,
					&prefix,
					after.as_deref(),
					*limit,
				)?;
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
						crate::Kind::ResourcePermission.to_i32().unwrap(),
						resource_bytes.as_ref(),
					),
				);
				let (entries, next) = Self::get_verification_entry_page_with_transaction(
					db,
					subspace,
					transaction,
					&prefix,
					after.as_deref(),
					*limit,
				)?;
				let permissions = entries
					.into_iter()
					.map(|(key, value)| {
						let crate::Key::Permission(crate::permission::Key::ResourcePermission {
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
				let principals =
					Self::try_get_sandbox_with_transaction(db, subspace, transaction, sandbox)?
						.and_then(|sandbox| sandbox.data)
						.map(|data| (data.data.creator, data.data.owner));

				Output::SandboxPrincipals(principals)
			},
			Request::Specifier { specifier } => {
				let id = Self::try_get_node_with_transaction(db, subspace, transaction, specifier)?;

				Output::Id(id)
			},
			Request::SubjectPermissions {
				after,
				limit,
				subject,
			} => {
				let (next, permissions) =
					Self::get_verification_subject_permissions_with_transaction(
						db,
						subspace,
						transaction,
						subject,
						after.as_deref(),
						*limit,
					)?;

				Output::Permissions { next, permissions }
			},

			Request::Secret { secret } => {
				let secret =
					Self::try_get_secret_with_transaction(db, subspace, transaction, secret)?;

				Output::Secret(secret)
			},
			Request::Tag { tag } => {
				let tag = Self::try_get_tag_with_transaction(db, subspace, transaction, tag)?;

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
					&(crate::Kind::TargetTag.to_i32().unwrap(), target.as_ref()),
				);
				let (keys, next) = Self::get_verification_key_page_with_transaction(
					db,
					subspace,
					transaction,
					&prefix,
					after.as_deref(),
					*limit,
				)?;
				let tags = keys
					.into_iter()
					.map(|key| {
						let crate::Key::Tag(crate::tag::Key::TargetTag { tag, .. }) = key else {
							return Err(tg::error!("unexpected key type"));
						};

						Ok(tag)
					})
					.collect::<tg::Result<Vec<_>>>()?;

				Output::Tags { next, tags }
			},
		};

		Ok(output)
	}

	fn get_verification_permission_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RoTxn<'_>,
		permission: tg::authorization::Permission,
		resource: &tg::Id,
		subject: &tg::authorization::Subject,
	) -> tg::Result<Option<tangram_index::permission::Fact>> {
		let key = crate::Key::Permission(crate::permission::Key::ResourcePermission {
			resource: resource.clone(),
			subject: subject.clone(),
		});
		let key = Self::pack(subspace, &key);
		let value = db
			.get(transaction, &key)
			.map_err(|error| tg::error!(!error, "failed to get a verification fact"))?;
		let value = value
			.map(crate::permission::PermissionValue::deserialize)
			.transpose()?;
		let permission = value.and_then(|value| {
			let sources = value.permissions.get(&permission)?;
			let fact = sources.fact(permission, resource, subject);
			Some(fact)
		});

		Ok(permission)
	}

	fn get_verification_key_page_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RoTxn<'_>,
		prefix: &[u8],
		after: Option<&[u8]>,
		limit: usize,
	) -> tg::Result<(Vec<crate::Key>, Option<Vec<u8>>)> {
		let (entries, next) = Self::get_verification_entry_page_with_transaction(
			db,
			subspace,
			transaction,
			prefix,
			after,
			limit,
		)?;
		let keys = entries.into_iter().map(|(key, _)| key).collect();

		Ok((keys, next))
	}

	fn get_verification_entry_page_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RoTxn<'_>,
		prefix: &[u8],
		after: Option<&[u8]>,
		limit: usize,
	) -> tg::Result<(Vec<(crate::Key, Vec<u8>)>, Option<Vec<u8>>)> {
		let start = if let Some(after) = after {
			let mut start = after.to_vec();
			start.push(0);
			start
		} else {
			prefix.to_vec()
		};
		let range = (
			std::ops::Bound::Included(start.as_slice()),
			std::ops::Bound::Unbounded,
		);
		let iter = db
			.range(transaction, &range)
			.map_err(|error| tg::error!(!error, "failed to page verification relationships"))?;
		let mut entries = Vec::new();
		let mut last = None;
		for entry in iter.take(limit) {
			let (key, value) = entry.map_err(|error| {
				tg::error!(!error, "failed to read a verification relationship")
			})?;
			if !key.starts_with(prefix) {
				break;
			}
			last = Some(key.to_vec());
			let key = Self::unpack(subspace, key)?;
			entries.push((key, value.to_vec()));
		}
		let after = (entries.len() == limit).then_some(last).flatten();

		Ok((entries, after))
	}

	fn get_verification_subject_permissions_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RoTxn<'_>,
		subject: &tg::authorization::Subject,
		after: Option<&[u8]>,
		limit: usize,
	) -> tg::Result<(Option<Vec<u8>>, Vec<tangram_index::permission::Fact>)> {
		let prefix = Self::pack(
			subspace,
			&(
				crate::Kind::SubjectPermission.to_i32().unwrap(),
				subject.to_string(),
			),
		);
		let (entries, next) = Self::get_verification_entry_page_with_transaction(
			db,
			subspace,
			transaction,
			&prefix,
			after,
			limit,
		)?;
		let permissions = entries
			.into_iter()
			.map(|(key, value)| {
				let crate::Key::Permission(crate::permission::Key::SubjectPermission {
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

		Ok((next, permissions))
	}
}
