use {
	crate::{
		Arg, Config,
		engine::Batch,
		search::{AncestorNodeRead, DelegationRead, Read, ReadOutput},
	},
	tangram_client::prelude::*,
};

#[test]
fn a_subtree_request_admits_a_bounded_number_of_edges() {
	let max_edges = Config::default().permissions.ancestor.max_edges;
	for processes in [8, 32, 128] {
		let (_, edges) = subtree_edges(processes);
		// The request has one budget for its own searches and one for the searches of its dependencies, and the search that spends the last of a budget can exceed it by its own.
		assert!(
			edges <= max_edges * 4,
			"edges for {processes} processes: {edges}"
		);
	}
}

// Verify the subtree permission on an object that no permission reaches and that is a command object of a number of processes, and count the proof edges that the search retains.
fn subtree_edges(processes: usize) -> (crate::Outcome, usize) {
	let permission = tg::authorization::Permission::Object(
		tg::authorization::permission::object::Permission::Subtree,
	);
	let permissions = tg::authorization::permission::Set::from_permission(permission);
	let object = tg::object::Id::new(tg::object::Kind::Blob, &vec![0].into());
	let arg = Arg {
		requested: permissions,
		required: permissions,
		resource: tg::Selector::Id(object.into()),
		subject: None,
		tokens: Vec::new(),
	};
	let principal = tg::Principal::Process(tg::process::Id::new());
	let processes = (0..processes)
		.map(|_| tg::process::Id::new())
		.collect::<Vec<_>>();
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
	while !batch.complete() {
		for read in batch.take_reads(4).unwrap() {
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

	(outcome, edges)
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
