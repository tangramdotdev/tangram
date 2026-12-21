use {
	crate::batch::{
		Arg, Config,
		engine::Batch,
		search::{AncestorNodeRead, DelegationRead, Read, ReadOutput},
	},
	std::collections::BTreeSet,
	tangram_client::prelude::*,
};

struct Work {
	edges: usize,
	outcome: crate::batch::Outcome,
	reads: usize,
	repeats: usize,
}

#[test]
fn a_subtree_request_does_a_bounded_amount_of_work() {
	let max_edges = Config::default().permissions.ancestor.max_edges;
	for processes in [8, 32, 128, 450, 2000] {
		let Work {
			edges,
			outcome,
			reads,
			..
		} = subtree_work(processes, None);
		assert_ne!(
			outcome,
			crate::batch::Outcome::Satisfied,
			"processes: {processes}"
		);
		// The first search and the final searches each have one budget of edges for the ancestor search and one for the descendant search.
		assert!(
			edges <= max_edges * 4,
			"edges for {processes} processes: {edges}"
		);
		// Each admitted edge or node can request several facts.
		assert!(
			reads <= max_edges * 8,
			"reads for {processes} processes: {reads}"
		);
	}
}

#[test]
fn a_subtree_request_is_satisfied_through_one_of_many_processes() {
	let max_edges = Config::default().permissions.ancestor.max_edges;
	for grantor in [0, 100, 449] {
		let Work {
			edges,
			outcome,
			reads,
			..
		} = subtree_work(450, Some(grantor));
		assert_eq!(
			outcome,
			crate::batch::Outcome::Satisfied,
			"grantor: {grantor}"
		);
		assert!(edges <= max_edges * 4, "grantor: {grantor}, edges: {edges}");
		assert!(reads <= max_edges * 8, "grantor: {grantor}, reads: {reads}");
	}
}

#[test]
fn a_subtree_request_does_not_request_more_facts_again_with_more_processes() {
	// The checks of the principal against the object are requested by both searches, whatever the number of processes.
	let Work { repeats: few, .. } = subtree_work(8, None);
	for processes in [32, 128, 450] {
		let Work { repeats, .. } = subtree_work(processes, None);
		assert!(
			repeats <= few,
			"repeats for {processes} processes: {repeats}, and for 8 processes: {few}"
		);
	}
}

// Verify the subtree permission on an object that is a command object of a number of processes, and count the proof edges that the search retains, the reads that it makes, and the requests for a fact that it requested before. No permission reaches the object unless there is a grantor, which is the process at an index in the order of the IDs that holds the node permission on the object and whose command objects a grant of the request authorizes.
fn subtree_work(processes: usize, grantor: Option<usize>) -> Work {
	let permission = tg::authorization::Permission::Object(
		tg::authorization::permission::object::Permission::Subtree,
	);
	let permissions = tg::authorization::permission::Set::from_permission(permission);
	let object = tg::object::Id::new(tg::object::Kind::Blob, &vec![0].into());
	let mut processes = (0..processes)
		.map(|_| tg::process::Id::new())
		.collect::<Vec<_>>();
	processes.sort();
	let grantor = grantor.map(|index| processes[index].clone());
	let grants = grantor
		.iter()
		.map(|grantor| tg::authorization::Grant {
			expires_at: i64::MAX,
			permissions: vec![tg::authorization::Permission::Process(
				tg::authorization::permission::process::Permission::NodeCommandObjects,
			)],
			subject: None,
			root: None,
			sync: None,
			resource: grantor.clone().into(),
		})
		.collect();
	let direct = grantor
		.iter()
		.map(|grantor| crate::batch::search::Permission {
			direct: true,
			permission: tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Node,
			),
			resource: object.clone().into(),
			subject: tg::authorization::Subject::Process(grantor.clone()),
		})
		.collect::<Vec<_>>();
	let arg = Arg {
		requested: permissions,
		required: permissions,
		resource: tg::Selector::Id(object.clone().into()),
		subject: None,
		grants,
	};
	let principal = tg::Principal::Process(tg::process::Id::new());
	let page = |after: &Option<Vec<u8>>, limit: usize| {
		let start = after.as_ref().map_or(0, |after| {
			usize::from_le_bytes(after.clone().try_into().unwrap())
		});
		let end = processes.len().min(start + limit);
		let next = (end < processes.len()).then(|| end.to_le_bytes().to_vec());
		let processes = processes[start..end]
			.iter()
			.map(|process| {
				(
					process.clone(),
					tangram_index::process::object::Kind::Command,
				)
			})
			.collect();
		ReadOutput::ObjectProcesses { next, processes }
	};
	let mut batch = Batch::new(&[arg], Config::default(), &principal).unwrap();
	let mut reads = 0;
	let mut repeats = 0;
	let mut requested = BTreeSet::new();
	while !batch.complete() {
		for read in batch.take_reads(4).unwrap() {
			reads += 1;
			for fact in facts(&read) {
				if !requested.insert(fact) {
					repeats += 1;
				}
			}
			let output = match &read {
				Read::AncestorNode {
					read: AncestorNodeRead::ObjectProcesses { after, limit, .. },
					..
				}
				| Read::Delegation {
					after,
					limit,
					read: DelegationRead::ObjectProcesses,
					..
				} => page(after, *limit),
				Read::AncestorNode {
					read: AncestorNodeRead::ResourcePermissions { resource, .. },
					..
				} if *resource == tg::Id::from(object.clone()) => ReadOutput::Permissions {
					next: None,
					permissions: direct.clone(),
				},
				Read::Delegation {
					read: DelegationRead::Delegations,
					..
				} => ReadOutput::Delegations {
					delegations: Vec::new(),
					next: None,
				},
				Read::Process { .. } => ReadOutput::Process(Some(process())),
				read => super::default_output(read),
			};
			batch.apply(read, output).unwrap();
		}
	}
	let edges = batch
		.searches
		.iter()
		.map(|search| search.state.verification_edges())
		.sum();
	let outcome = batch.into_outcomes().unwrap().pop().unwrap();

	Work {
		edges,
		outcome,
		reads,
		repeats,
	}
}

// Name the facts that a read requests, without the key that the search requests them for.
fn facts(read: &Read) -> Vec<String> {
	match read {
		Read::AncestorChecks(checks) => checks
			.candidates()
			.iter()
			.flat_map(crate::batch::search::AncestorCandidate::checks)
			.map(|check| format!("{check:?}"))
			.collect(),
		Read::AncestorNode { read, .. } => vec![format!("{read:?}")],
		Read::Delegation {
			after,
			read,
			resource,
			..
		} => vec![format!("{read:?} {resource} {after:?}")],
		Read::DescendantChecks(checks) => checks
			.candidates()
			.iter()
			.flat_map(|candidate| candidate.proofs().iter().flatten())
			.map(|check| format!("{check:?}"))
			.collect(),
		Read::ObjectParents { after, object, .. } => {
			vec![format!("object parents {object} {after:?}")]
		},
		Read::ProcessParents { after, process, .. } => {
			vec![format!("process parents {process} {after:?}")]
		},
		read => vec![format!("{read:?}")],
	}
}

fn process() -> tangram_index::process::Process {
	tangram_index::process::Process {
		boot: None,
		command_id: tg::object::Id::new(tg::object::Kind::Blob, &vec![255].into()),
		created_at: None,
		creator: tg::Principal::User(tg::user::Id::new()),
		location: None,
		metadata: tg::process::Metadata::default(),
		owner: tg::Principal::User(tg::user::Id::new()),
		reference_count: 0,
		sandbox: None,
		sequence: 0,
		set: tangram_index::process::Set::default(),
		status: None,
		storage: tangram_index::process::storage::Set::default(),
		touched_at: 0,
	}
}
