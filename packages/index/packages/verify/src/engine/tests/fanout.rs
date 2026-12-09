use {
	crate::{
		Arg, Config,
		engine::Batch,
		facts,
		search::{AncestorNodeRead, DelegationRead, Read, ReadOutput},
	},
	std::{
		collections::BTreeMap,
		ops::ControlFlow,
		sync::{Arc, Mutex},
	},
	tangram_client::prelude::*,
};

#[tokio::test]
async fn one_widely_referenced_object_is_bounded() {
	let (outcomes, work) = run(1).await;
	assert_eq!(outcomes, [crate::Outcome::Exhausted]);
	// Each admitted dependency can request several fact kinds.
	let max_edges = Config::default().permissions.ancestor.max_edges;
	assert!(work <= max_edges * 8, "work: {work}");
}

#[tokio::test]
async fn a_batch_of_widely_referenced_objects_is_bounded() {
	let (_, one) = run(1).await;
	let (outcomes, many) = run(64).await;
	assert!(
		outcomes
			.iter()
			.all(|outcome| *outcome == crate::Outcome::Exhausted)
	);
	// A batch must not multiply the budget of one search by its number of arguments.
	assert!(
		many <= one * 4,
		"work for 1 argument: {one}, for 64: {many}"
	);
}

#[test]
fn a_subtree_request_admits_a_bounded_number_of_edges() {
	let max_edges = Config::default().permissions.ancestor.max_edges;
	for processes in [8, 32, 128] {
		let (_, edges) = subtree_edges(processes);
		// The request has one ancestor search and one descendant search for each of the subtree and node permissions.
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

// Verify a node permission on each of a number of objects that no permission reaches, each of which is a command object of an unbounded number of processes, and count the facts that are read.
async fn run(roots: usize) -> (Vec<crate::Outcome>, usize) {
	let node = tg::authorization::Permission::Object(
		tg::authorization::permission::object::Permission::Node,
	);
	let permissions = tg::authorization::permission::Set::from_permission(node);
	let args = (0..roots)
		.map(|index| {
			let object =
				tg::object::Id::new(tg::object::Kind::Blob, &index.to_le_bytes().to_vec().into());
			Arg {
				requested: permissions,
				required: permissions,
				resource: tg::Selector::Id(object.into()),
				subject: None,
				tokens: Vec::new(),
			}
		})
		.collect::<Vec<_>>();
	let principal = tg::Principal::Process(tg::process::Id::new());
	let work = Arc::new(Mutex::new(BTreeMap::<&'static str, usize>::new()));
	let (client, receiver) = facts::channel::<!>(2);
	let search = async move {
		let ControlFlow::Break(outputs) =
			Batch::verify(&args, client.clone(), Config::default(), &principal)
				.await
				.unwrap();
		drop(client);
		outputs
			.into_iter()
			.map(|output| output.outcome)
			.collect::<Vec<_>>()
	};
	let serve = facts::serve(receiver, 2, {
		let work = work.clone();
		move |request| {
			let work = work.clone();
			async move {
				let (name, output, facts) = match request {
					facts::Request::ObjectProcesses { after, limit, .. } => {
						let next = after
							.unwrap_or_default()
							.first()
							.copied()
							.unwrap_or(0)
							.saturating_add(1);
						let processes = Vec::from_fn(limit, |_| {
							(
								tg::process::Id::new(),
								tangram_index::process::object::Kind::Command,
							)
						});
						(
							"object_processes",
							facts::Output::ObjectProcesses {
								next: Some(vec![next]),
								processes,
							},
							limit,
						)
					},
					facts::Request::Process { .. } => {
						("process", facts::Output::Process(Some(process())), 1)
					},
					facts::Request::ProcessParents { .. } => (
						"process_parents",
						facts::Output::Ids {
							ids: Vec::new(),
							next: None,
						},
						0,
					),
					facts::Request::Id { id } => ("id", facts::Output::Id(Some(id)), 1),
					facts::Request::Delegations { .. } => (
						"delegations",
						facts::Output::Delegations {
							delegations: Vec::new(),
							next: None,
						},
						0,
					),
					facts::Request::ResourcePermissions { .. } => (
						"resource_permissions",
						facts::Output::Permissions {
							next: None,
							permissions: Vec::new(),
						},
						0,
					),
					facts::Request::SubjectPermissions { .. } => (
						"subject_permissions",
						facts::Output::Permissions {
							next: None,
							permissions: Vec::new(),
						},
						0,
					),
					facts::Request::TargetTags { .. } => (
						"target_tags",
						facts::Output::Tags {
							next: None,
							tags: Vec::new(),
						},
						0,
					),
					facts::Request::ObjectParents { .. } => (
						"object_parents",
						facts::Output::Ids {
							ids: Vec::new(),
							next: None,
						},
						0,
					),
					facts::Request::ObjectChildren { .. } => (
						"object_children",
						facts::Output::Ids {
							ids: Vec::new(),
							next: None,
						},
						0,
					),
					facts::Request::ProcessChildren { .. } => (
						"process_children",
						facts::Output::Ids {
							ids: Vec::new(),
							next: None,
						},
						0,
					),
					facts::Request::CreatorProcesses { .. }
					| facts::Request::OwnerProcesses { .. }
					| facts::Request::CreatorSandboxes { .. }
					| facts::Request::OwnerSandboxes { .. } => (
						"principal_lists",
						facts::Output::Ids {
							ids: Vec::new(),
							next: None,
						},
						0,
					),
					facts::Request::MemberGroups { .. } => (
						"member_groups",
						facts::Output::MemberGroups {
							groups: Vec::new(),
							next: None,
						},
						0,
					),
					facts::Request::MemberOrganizations { .. } => (
						"member_organizations",
						facts::Output::MemberOrganizations {
							next: None,
							organizations: Vec::new(),
						},
						0,
					),
					facts::Request::ProcessObjects { .. } => (
						"process_objects",
						facts::Output::ProcessObjects {
							next: None,
							objects: Vec::new(),
						},
						0,
					),
					facts::Request::ProcessObject { .. } => (
						"process_object",
						facts::Output::ProcessObjectKinds(Vec::new()),
						0,
					),
					facts::Request::ProcessChild { .. }
					| facts::Request::ObjectChild { .. }
					| facts::Request::ObjectIndexed { .. }
					| facts::Request::ProcessObjectPermission { .. } => ("bools", facts::Output::Bool(false), 0),
					facts::Request::SandboxPrincipals { .. } => (
						"sandbox_principals",
						facts::Output::SandboxPrincipals(None),
						0,
					),
					request => panic!("unexpected fact request: {request:?}"),
				};
				*work.lock().unwrap().entry(name).or_default() += 1 + facts;
				Ok(ControlFlow::Break(output))
			}
		}
	});
	let (outcomes, ()) = futures::future::join(search, serve).await;
	let work = work.lock().unwrap().values().sum();

	(outcomes, work)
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
