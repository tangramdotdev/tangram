use {
	crate::{Authorization, Item, batch, cache::Lookup},
	std::collections::BTreeMap,
	tangram_client::{authorization::Subject, id::Kind, prelude::*},
	tangram_index::{
		Index as _,
		verify::facts::{Output, Request},
	},
	tangram_server_core::config::{PermissionSearches, verification_search_config},
};

impl Lookup<'_> {
	pub(super) async fn verify_principals(
		&self,
		items: &mut [Item],
		positions: &[usize],
		subject: Option<&Subject>,
		named: &PermissionSearches,
	) -> tg::Result<()> {
		// Read each process or sandbox once, without following any graph edges.
		let mut resources = BTreeMap::<_, Vec<usize>>::new();
		for &position in positions {
			let item = &items[position];
			if let tg::Selector::Id(id) = &item.resource
				&& matches!(id.kind(), Kind::Process | Kind::Sandbox)
				&& !item.missing_permissions().is_empty()
			{
				resources.entry(id.clone()).or_default().push(position);
			}
		}
		if resources.is_empty() {
			return Ok(());
		}
		let requests = resources
			.keys()
			.map(|id| match id.kind() {
				Kind::Process => Request::Process {
					process: id.clone().try_into().unwrap(),
				},
				Kind::Sandbox => Request::SandboxPrincipals {
					sandbox: id.clone().try_into().unwrap(),
				},
				_ => unreachable!(),
			})
			.collect();
		let facts = self
			.session
			.server
			.index
			.read_verification_facts(requests)
			.await?;
		let mut checks = BTreeMap::<_, Vec<_>>::new();
		for (positions, fact) in resources.into_values().zip(facts) {
			let (creator, owner) = match fact {
				Output::Process(Some(process)) => (process.creator, process.owner),
				Output::SandboxPrincipals(Some(pair)) => pair,
				Output::Process(None) | Output::SandboxPrincipals(None) => continue,
				_ => return Err(tg::error!("unexpected principal lookup result")),
			};
			for position in positions {
				let item = &mut items[position];
				let principals = [&creator, &owner];
				let matches = |principal: &tg::Principal| {
					!principal.is_anonymous()
						&& match subject {
							Some(subject) => principal.to_subject() == *subject,
							None => principal == &item.principal,
						}
				};
				if matches(&creator) || matches(&owner) {
					item.insert_indexed(Authorization {
						permissions: item.requested,
						expires_at: None,
					});
					continue;
				}
				// Membership is a named search. Only an exact match above can use a process or sandbox principal.
				for principal in principals {
					let resource = match principal {
						tg::Principal::Group(id) => tg::Id::from(id.clone()),
						tg::Principal::Organization(id) => tg::Id::from(id.clone()),
						_ => continue,
					};
					for permission in item.requested.iter() {
						let required = batch::permission_for_principal(&resource, permission)?;
						checks
							.entry((item.principal.clone(), resource.clone(), required))
							.or_default()
							.push((position, permission));
					}
				}
			}
		}
		if checks.is_empty() {
			return Ok(());
		}
		let args = checks
			.keys()
			.map(|(principal, id, permission)| {
				(
					principal.clone(),
					batch::Arg {
						entries: Vec::new(),
						requested: (*permission).into(),
						required: (*permission).into(),
						resource: tg::Selector::Id(id.clone()),
						subject: subject.cloned(),
					},
				)
			})
			.collect();
		let outputs = batch::search(self, args, verification_search_config(named)).await?;
		for (((_, resource, required), targets), output) in checks.into_iter().zip(outputs) {
			if output.permissions.contains(required) {
				let expiration = self.session.server.permission_expiration(&resource);
				let expires_at = Some(
					output
						.expires_at
						.map_or(expiration, |end| end.min(expiration)),
				);
				for (position, permission) in targets {
					items[position].insert_permissions(&[permission], expires_at);
				}
			}
		}
		Ok(())
	}
}
