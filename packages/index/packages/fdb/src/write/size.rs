use tangram_client::prelude::*;

/// The estimated bytes of the key and the value of a record that one ID keys.
const RECORD: usize = 128;

/// The estimated bytes of a key that relates two IDs, whose value is empty or small.
const RELATION: usize = 96;

/// The estimated bytes of the fragments of a process's data.
const PROCESS_DATA: usize = 2048;

/// Estimate the bytes of the keys and values that a call's writes set, which is what counts toward the size of their transaction.
#[must_use]
pub(crate) fn arg(arg: &tangram_index::write::Arg) -> usize {
	arg.writes.iter().map(write).sum()
}

/// Estimate the bytes of the keys and values that a write sets. Keep this in step with what each write sets.
#[must_use]
#[allow(
	clippy::match_same_arms,
	reason = "each arm describes what its own writes set, even when two estimates are equal"
)]
pub(crate) fn write(write: &tangram_index::Write) -> usize {
	match write {
		// A delete of one key.
		tangram_index::Write::DeleteCapture(_) => RELATION,

		// A delete of a record and its clean key.
		tangram_index::Write::DeleteCheckout(_) => RECORD + RELATION,

		// A delete of each of a subject's delegations and their expirations.
		tangram_index::Write::DeleteDelegations(_) => 4 * RELATION,

		// A delete of a record and the relations that name it.
		tangram_index::Write::DeleteGroup(_)
		| tangram_index::Write::DeleteOrganization(_)
		| tangram_index::Write::DeleteSecret(_)
		| tangram_index::Write::DeleteTag(_)
		| tangram_index::Write::DeleteUser(_) => RECORD + 5 * RELATION,

		// A delete of a member and its reverse.
		tangram_index::Write::DeleteGroupMember(_)
		| tangram_index::Write::DeleteOrganizationMember(_) => 2 * RELATION,

		// A delete of a permission, its reverse, its expiration, and the update that it enqueues.
		tangram_index::Write::DeletePermission(arg) => 4 * RELATION + visibility(&arg.resource),

		// A delete of a runner push and its created at key.
		tangram_index::Write::DeleteRunnerPush(_) => 2 * RELATION,

		// A delete of a record and its clean key.
		tangram_index::Write::DeleteSandbox(_) => RECORD + 2 * RELATION,

		// A delete of an entry in a scheduler's queue and its reverse.
		tangram_index::Write::DeleteSchedulerProcess(_)
		| tangram_index::Write::DeleteSchedulerSandbox(_) => 3 * RELATION,

		// A put of a capture's entry, whose value holds its roots.
		tangram_index::Write::EnqueueCapture(arg) => capture(arg),

		// A put of a storage entry, its reverse, its clean key, its deltas, and the update that it enqueues.
		tangram_index::Write::PutAccountObject(_) | tangram_index::Write::PutAccountProcess(_) => {
			ACCOUNT
		},

		// A put of a record, its clean key, and its reference.
		tangram_index::Write::PutCheckout(_) => RECORD + 3 * RELATION,

		// A put of a delegation, its reverse, its expiration, and the update that it enqueues.
		tangram_index::Write::PutDelegation(_) => DELEGATION,

		// A put of a group, its ancestor groups, and their visibility entries.
		tangram_index::Write::PutGroup(arg) => group(arg),

		// A put of the record, its specifier, and its ordered child entry.
		tangram_index::Write::PutOrganization(_) | tangram_index::Write::PutUser(_) => {
			2 * RECORD + 2 * RELATION
		},

		// A put of a member and its reverse.
		tangram_index::Write::PutGroupMember(_)
		| tangram_index::Write::PutOrganizationMember(_) => 2 * RELATION,

		// A put of a record.
		tangram_index::Write::PutIndexer(_)
		| tangram_index::Write::PutScheduler(_)
		| tangram_index::Write::UpdateIndexer(_) => RECORD,

		// A put of a record, a relation to and from each child, a propagation from each child of an incomplete object, the clean key, the update that it enqueues, the storage entry of its account, and its permissions.
		tangram_index::Write::PutObject(arg) => {
			let relations = if arg.complete() { 2 } else { 3 };
			let account = if arg.account.is_some() { ACCOUNT } else { 0 };
			RECORD
				+ arg.children.len() * relations * RELATION
				+ 2 * RELATION
				+ account
				+ arg.permissions.len() * PERMISSION
		},

		// A put of a permission, its reverse, its expiration, and the update that it enqueues.
		tangram_index::Write::PutPermission(arg) => permission(arg),

		tangram_index::Write::PutProcess(arg) => process_puts(arg),

		// A put of a record and its scheduler's relation.
		tangram_index::Write::PutRunner(arg) => {
			RECORD
				+ arg
					.runner
					.detached_sandboxes
					.iter()
					.map(|sandbox| sandbox.state.len())
					.sum::<usize>()
		},
		tangram_index::Write::PutRunnerScheduler(_) => RECORD + 2 * RELATION,

		// A put of a runner push and its created at key.
		tangram_index::Write::PutRunnerPush(arg) => {
			RECORD + arg.push.objects.len() * RELATION + RELATION
		},

		// A put of a record, its clean key, its relations to its principal, runner, and scheduler, the handoff, its permissions, and the process that it carries.
		tangram_index::Write::PutSandbox(arg) => {
			let processes = arg.processes.as_ref().map_or(0, Vec::len);
			let queue = match &arg.queue {
				Some(tangram_index::sandbox::put::Queue::Delete(_)) => 3 * RELATION,
				Some(tangram_index::sandbox::put::Queue::Put(put)) => {
					RECORD + put.request.len() + 2 * RELATION
				},
				None => 0,
			};
			2 * RECORD
				+ 9 * RELATION
				+ arg.permissions.len() * PERMISSION
				+ processes * 2 * RELATION
				+ queue
				+ arg.process.as_deref().map_or(0, process_puts)
		},

		// A put of a boot's request in a scheduler's queue and its reverse.
		tangram_index::Write::PutSchedulerSandbox(arg) => RECORD + arg.request.len() + 2 * RELATION,

		// A put of a record, its specifier, its parent's relation, its groups, and its permissions.
		tangram_index::Write::PutSecret(arg) => {
			2 * RECORD
				+ 4 * RELATION
				+ arg.groups.iter().map(group).sum::<usize>()
				+ arg.permissions.iter().map(permission).sum::<usize>()
		},

		// A put of a record, its specifier, its relations to its parent and its target, its groups, its permissions, its captures, and the storage entry of its account.
		tangram_index::Write::PutTag(arg) => {
			let account = if arg.account.is_some() { ACCOUNT } else { 0 };
			2 * RECORD
				+ 6 * RELATION
				+ arg.groups.iter().map(group).sum::<usize>()
				+ arg.permissions.iter().map(permission).sum::<usize>()
				+ captures(&arg.captures)
				+ account
		},

		// A put of each record and its clean key.
		tangram_index::Write::TouchCheckouts(arg) => arg.ids.len() * (RECORD + RELATION),

		// A put of each record and its clean key, and the storage entry and the permission of its account.
		tangram_index::Write::TouchObjects(arg) => {
			let account = if arg.account.is_some() {
				ACCOUNT + PERMISSION
			} else {
				0
			};
			arg.ids.len() * (RECORD + RELATION + account)
		},

		// A put of each record and its clean key, and the storage entry and the permission of its account.
		tangram_index::Write::TouchProcesses(arg) => {
			let account = if arg.account.is_some() {
				ACCOUNT + PERMISSION
			} else {
				0
			};
			arg.ids.len() * (RECORD + RELATION + account)
		},
	}
}

/// The estimated bytes of a storage entry, its reverse, its clean key, its deltas, and the update that it enqueues.
const ACCOUNT: usize = 6 * RELATION;

/// The estimated bytes of a delegation, its reverse, its expiration, and the update that it enqueues.
const DELEGATION: usize = 4 * RELATION;

/// The estimated bytes of a permission, its reverse, its expiration, its clean key, and the update that it enqueues.
const PERMISSION: usize = 6 * RELATION;

/// Estimate the bytes of a capture's entry, whose value holds its roots.
fn capture(arg: &tangram_index::capture::enqueue::Arg) -> usize {
	RECORD + arg.roots.len() * RELATION
}

/// Estimate the bytes of the permissions, the delegations, and the capture entries that a put carries.
fn captures(captures: &tangram_index::capture::Captures) -> usize {
	captures.permissions.len() * PERMISSION
		+ captures.delegations.len() * DELEGATION
		+ captures.enqueues.iter().map(capture).sum::<usize>()
}

/// Estimate the bytes of a process put and of the put of the parent that it carries.
fn process_puts(arg: &tangram_index::process::put::Arg) -> usize {
	arg.puts().map(process).sum()
}

/// Estimate the bytes of a process's record, its data, its clean key, the update that it enqueues, a relation to and from each child and each object, a propagation from each child, its relations to its parent, principal, and sandbox, its permissions, its captures, the storage entry of its account, and its spawn request in a scheduler's queue.
fn process(arg: &tangram_index::process::put::Arg) -> usize {
	let data = if arg.data.is_some() { PROCESS_DATA } else { 0 };
	let children = arg.children.as_ref().map_or(0, Vec::len);
	let objects = arg.command.as_ref().map_or(0, Vec::len)
		+ arg
			.error
			.as_ref()
			.and_then(|update| update.as_ref().into_option())
			.map_or(0, Vec::len)
		+ arg
			.output
			.as_ref()
			.and_then(|update| update.as_ref().into_option())
			.map_or(0, Vec::len)
		+ usize::from(arg.log.is_some());
	let account = if arg.account.is_some() { ACCOUNT } else { 0 };
	let queue = arg
		.queue
		.as_ref()
		.map_or(0, |queue| RECORD + queue.request.len() + 2 * RELATION);
	RECORD
		+ data
		+ 8 * RELATION
		+ children * 3 * RELATION
		+ objects * 2 * RELATION
		+ arg.permissions.len() * PERMISSION
		+ captures(&arg.captures)
		+ account
		+ queue
}

fn group(arg: &tangram_index::group::put::Arg) -> usize {
	2 * RECORD
		+ 2 * RELATION
		+ arg.groups.iter().map(group).sum::<usize>()
		+ arg.permissions.iter().map(permission).sum::<usize>()
}

fn permission(arg: &tangram_index::permission::put::Arg) -> usize {
	PERMISSION + visibility(&arg.resource)
}

// Estimate a named resource and one ancestor when the permission does not carry the path.
fn visibility(resource: &tg::Id) -> usize {
	match resource.kind() {
		tg::id::Kind::Group
		| tg::id::Kind::Organization
		| tg::id::Kind::Secret
		| tg::id::Kind::Tag
		| tg::id::Kind::User => 2 * (RECORD + RELATION),
		_ => 0,
	}
}

#[cfg(test)]
mod tests {
	use tangram_client::prelude::*;

	#[test]
	fn an_object_put_grows_with_its_children() {
		let put = |children: usize, complete: bool| {
			let children = (0..children)
				.map(|index| tg::object::Id::from(tg::blob::Id::new(&index.to_be_bytes())))
				.collect();
			let mut metadata = tg::object::Metadata::default();
			if complete {
				metadata.subtree = tg::object::metadata::Subtree {
					count: Some(1),
					depth: Some(1),
					size: Some(1),
					solvable: Some(false),
					solved: Some(true),
				};
			}
			let arg = tangram_index::object::put::Arg {
				account: None,
				cached: false,
				checkout: None,
				children,
				id: tg::object::Id::from(tg::blob::Id::new(b"object")),
				metadata,
				permissions: Vec::new(),
				put: [0; 16],
				storage: tangram_index::object::storage::Set::default(),
				time_to_touch: std::time::Duration::ZERO,
				touched_at: 0,
			};
			super::write(&tangram_index::Write::PutObject(Box::new(arg)))
		};
		assert!(put(0, false) > 0);
		assert_eq!(put(4, false) - put(0, false), 4 * 3 * super::RELATION);
	}
}
