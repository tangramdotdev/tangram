use {
	futures::{FutureExt as _, future::BoxFuture},
	tangram_client::prelude::*,
	tangram_server_core::Session,
};

#[cfg(test)]
mod tests;

/// The component.
#[derive(Clone, Default)]
pub struct Component {}

impl Component {
	#[must_use]
	pub fn new() -> Self {
		Self::default()
	}

	pub(crate) async fn authorize_owner(
		session: &Session,
		owner: Option<&tg::Principal>,
	) -> tg::Result<()> {
		let Some(owner) = owner else {
			return Ok(());
		};
		let authorized = match owner.to_id() {
			Some(id) => {
				let permission = tangram_server_grant_common::write_permission_for_resource(&id)?;
				session
					.verify(
						tangram_server_core::verify::Arg::new(tg::Selector::Id(id))
							.required(permission),
					)
					.await?
					.check_exhaustion()?
					.permissions
					.contains(permission)
			},
			None => matches!(session.context.principal, tg::Principal::Root),
		};
		if !authorized {
			return Err(tg::error!("unauthorized"));
		}
		Ok(())
	}

	pub(crate) fn update_value_data_referents_for_location(
		data: &mut tg::value::Data,
		location: &tg::Location,
	) {
		match data {
			tg::value::Data::Array(array) => {
				for value in array {
					Self::update_value_data_referents_for_location(value, location);
				}
			},
			tg::value::Data::Map(map) => {
				for value in map.values_mut() {
					Self::update_value_data_referents_for_location(value, location);
				}
			},
			tg::value::Data::Module(module) => {
				module.referent.options.location = Some(location.clone());
			},
			tg::value::Data::Mutation(mutation) => {
				Self::update_mutation_data_referents_for_location(mutation, location);
			},
			tg::value::Data::Object(object) => {
				object.options.location = Some(location.clone());
			},
			tg::value::Data::Template(template) => {
				Self::update_template_data_referents_for_location(template, location);
			},
			tg::value::Data::Bool(_)
			| tg::value::Data::Bytes(_)
			| tg::value::Data::Null
			| tg::value::Data::Number(_)
			| tg::value::Data::Placeholder(_)
			| tg::value::Data::Secret(_)
			| tg::value::Data::String(_) => {},
		}
	}

	pub(crate) fn update_process_data_referents_for_location(
		data: &mut tg::process::Data,
		location: &tg::Location,
	) {
		data.command.options.location = Some(location.clone());
		if let tg::Either::Left(command) = &mut data.command.node {
			Self::update_process_command_referents_for_location(command, location);
		}
		if let Some(children) = &mut data.children {
			for child in children {
				Self::update_process_child_referent_for_location(child, location);
			}
		}
		if let Some(error) = &mut data.error {
			error.options.location = Some(location.clone());
			if let tg::Either::Left(error) = &mut error.node {
				Self::update_error_data_referents_for_location(error, location);
			}
		}
		if let Some(log) = &mut data.log {
			log.options.location = Some(location.clone());
		}
		if let Some(output) = &mut data.output {
			output.options.location = Some(location.clone());
			Self::update_value_data_referents_for_location(&mut output.node, location);
		}
	}

	pub(crate) fn update_process_child_referent_for_location(
		child: &mut tg::process::data::Child,
		location: &tg::Location,
	) {
		// Preserve the child's region when translating the parent's location.
		let child_location = match (&child.process.options.location, location) {
			(Some(tg::Location::Local(local)), tg::Location::Local(parent)) => {
				tg::Location::Local(tg::location::Local {
					region: local.region.clone().or_else(|| parent.region.clone()),
				})
			},
			(Some(tg::Location::Local(local)), tg::Location::Remote(remote)) => {
				tg::Location::Remote(tg::location::Remote {
					name: remote.name.clone(),
					region: local.region.clone().or_else(|| remote.region.clone()),
				})
			},
			(Some(child_location), _) => child_location.clone(),
			(None, _) => location.clone(),
		};

		child.process.options.location = Some(child_location);
	}

	pub(crate) fn update_process_command_referents_for_location(
		command: &mut tg::process::data::Command,
		location: &tg::Location,
	) {
		command.executable.options.location = Some(location.clone());
		if let Some(stdin) = &mut command.stdin {
			stdin.options.location = Some(location.clone());
		}
		for value in command.args.iter_mut().chain(command.env.values_mut()) {
			let (tg::command::data::Value::String(value) | tg::command::data::Value::Value(value)) =
				value;
			Self::update_value_data_referents_for_location(value, location);
		}
	}

	pub(crate) fn update_error_data_referents_for_location(
		data: &mut tg::error::Data,
		location: &tg::Location,
	) {
		if let Some(diagnostics) = &mut data.diagnostics {
			for diagnostic in diagnostics {
				if let Some(location_data) = &mut diagnostic.location {
					location_data.module.referent.options.location = Some(location.clone());
				}
			}
		}
		if let Some(location_data) = &mut data.location {
			Self::update_error_location_data_referents_for_location(location_data, location);
		}
		if let Some(source) = &mut data.source {
			source.options.location = Some(location.clone());
			if let tg::Either::Left(error) = &mut source.node {
				Self::update_error_data_referents_for_location(error, location);
			}
		}
		if let Some(stack) = &mut data.stack {
			for location_data in stack {
				Self::update_error_location_data_referents_for_location(location_data, location);
			}
		}
	}

	pub(crate) fn update_error_location_data_referents_for_location(
		data: &mut tg::error::data::Location,
		location: &tg::Location,
	) {
		if let tg::error::data::File::Module(module) = &mut data.file {
			module.referent.options.location = Some(location.clone());
		}
	}

	pub(crate) fn update_mutation_data_referents_for_location(
		data: &mut tg::mutation::Data,
		location: &tg::Location,
	) {
		match data {
			tg::mutation::Data::Unset => {},
			tg::mutation::Data::Set { value } | tg::mutation::Data::SetIfUnset { value } => {
				Self::update_value_data_referents_for_location(value, location);
			},
			tg::mutation::Data::Prepend { values } | tg::mutation::Data::Append { values } => {
				for value in values {
					Self::update_value_data_referents_for_location(value, location);
				}
			},
			tg::mutation::Data::Prefix { template, .. }
			| tg::mutation::Data::Suffix { template, .. } => {
				Self::update_template_data_referents_for_location(template, location);
			},
			tg::mutation::Data::Merge { value } => {
				for value in value.values_mut() {
					Self::update_value_data_referents_for_location(value, location);
				}
			},
		}
	}

	pub(crate) fn update_template_data_referents_for_location(
		data: &mut tg::template::Data,
		location: &tg::Location,
	) {
		for component in &mut data.components {
			if let tg::template::data::Component::Artifact(artifact) = component {
				artifact.options.location = Some(location.clone());
			}
		}
	}

	pub(crate) async fn create_captures(
		session: &Session,
		resource: tg::Id,
		version: Option<String>,
		roots: Vec<tg::Referent<tg::Id>>,
		principal: tg::Principal,
		created_at: i64,
	) -> tg::Result<tangram_index::capture::Captures> {
		// Delegate between distinct processes so the index checks the parent's child list in the same transaction.
		if let tg::Principal::Process(source) = &principal
			&& resource.kind() == tg::id::Kind::Process
			&& resource != source.clone().into()
		{
			let roots = roots
				.into_iter()
				.map(|root| {
					let permissions =
						tangram_server_authorization_common::capturable_permissions(&root.node)?
							.empty_like();
					Ok((root, permissions))
				})
				.collect::<tg::Result<Vec<_>>>()?;
			return Self::create_captures_with_permissions(
				session, resource, version, roots, principal, created_at,
			);
		}

		// Check direct permissions as the source principal before scheduling background capture.
		let mut args = Vec::with_capacity(roots.len());
		for root in &roots {
			let requested =
				tangram_server_authorization_common::capturable_permissions(&root.node)?;
			args.push((
				principal.to_subject(),
				tangram_server_core::verify::Arg::new(root.clone())
					.optional(requested)
					.search(false)
					.syncs(false),
			));
		}

		let outputs = session
			.server
			.verify_batch(session.context.origin, args)
			.await?;
		let roots = std::iter::zip(roots, outputs).map(|(root, output)| (root, output.permissions));

		Self::create_captures_with_permissions(
			session, resource, version, roots, principal, created_at,
		)
	}

	pub(crate) fn create_captures_with_permissions(
		session: &Session,
		resource: tg::Id,
		version: Option<String>,
		roots: impl IntoIterator<Item = (tg::Referent<tg::Id>, tg::authorization::permission::Set)>,
		principal: tg::Principal,
		created_at: i64,
	) -> tg::Result<tangram_index::capture::Captures> {
		let subject = match resource.kind() {
			tg::id::Kind::Process if version.is_none() => {
				let process = tg::process::Id::try_from(resource.clone())?;
				tg::authorization::Subject::Process(process)
			},
			tg::id::Kind::Tag if version.is_some() => {
				let tag = tg::tag::Id::try_from(resource.clone())?;
				tg::authorization::Subject::Tag(tag)
			},
			_ => return Err(tg::error!("invalid capture resource or version")),
		};
		let mut captures = tangram_index::capture::Captures::default();
		let mut pending = Vec::new();
		for (resource, mut proven) in roots {
			let requested =
				tangram_server_authorization_common::capturable_permissions(&resource.node)?;
			let accepted = proven;
			for permission in requested.iter() {
				if accepted.iter().any(|proof| proof.implies(permission)) {
					proven.insert(permission.into());
				}
			}
			if principal.is_root() {
				proven = requested;
			}
			if !proven.is_empty() {
				let arg = tangram_index::permission::put::Arg {
					created_at,
					permissions: proven,
					resource: resource.node.clone(),
					source: tangram_index::permission::Source::Direct { expires_at: None },
					subject: subject.clone(),
					time_to_touch: None,
					version: version.clone(),
				};
				captures.permissions.push(arg);
			}
			if proven.contains(requested) {
				continue;
			}

			// Delegate only roots that still need capture.
			let time_to_live = i64::try_from(
				session
					.server
					.config
					.indexer
					.capture
					.delegation_time_to_live
					.as_secs(),
			)
			.map_err(|error| tg::error!(!error, "failed to convert the delegation ttl"))?;
			let expires_at = created_at
				.checked_add(time_to_live)
				.ok_or_else(|| tg::error!("the delegation expiration overflowed"))?;
			let source = match &principal {
				tg::Principal::Anonymous => tg::authorization::Subject::Public,
				source => source.try_to_subject()?,
			};
			if source != subject {
				let arg = tangram_index::delegation::put::Arg {
					expires_at,
					resource: resource.node.clone(),
					source,
					subject: subject.clone(),
					version: version.clone(),
				};
				captures.delegations.push(arg);
			}
			pending.push(resource);
		}
		if session.server.config.indexer.capture.enabled {
			captures.enqueues = enqueue_capture_args(principal, resource, version, pending);
		}

		Ok(captures)
	}
}

impl tangram_server_core::Component for Component {}

impl tangram_server_core::authorization::Component for Component {
	fn create_captures<'a>(
		&'a self,
		session: &'a Session,
		resource: tg::Id,
		version: Option<String>,
		roots: Vec<tg::Referent<tg::Id>>,
		principal: tg::Principal,
		created_at: i64,
	) -> BoxFuture<'a, tg::Result<tangram_index::capture::Captures>> {
		Self::create_captures(session, resource, version, roots, principal, created_at).boxed()
	}

	fn create_captures_with_permissions(
		&self,
		session: &Session,
		resource: tg::Id,
		version: Option<String>,
		roots: Vec<(tg::Referent<tg::Id>, tg::authorization::permission::Set)>,
		principal: tg::Principal,
		created_at: i64,
	) -> tg::Result<tangram_index::capture::Captures> {
		Self::create_captures_with_permissions(
			session, resource, version, roots, principal, created_at,
		)
	}

	fn authorize_owner<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		owner: Option<&'a tg::Principal>,
	) -> BoxFuture<'a, tg::Result<()>> {
		Self::authorize_owner(session, owner).boxed()
	}

	fn update_error_data_referents_for_location<'a>(
		&'a self,
		data: &'a mut tg::error::Data,
		location: &'a tg::Location,
	) {
		Self::update_error_data_referents_for_location(data, location);
	}

	fn update_process_child_referent_for_location<'a>(
		&'a self,
		child: &'a mut tg::process::data::Child,
		location: &'a tg::Location,
	) {
		Self::update_process_child_referent_for_location(child, location);
	}

	fn update_process_data_referents_for_location<'a>(
		&'a self,
		data: &'a mut tg::process::Data,
		location: &'a tg::Location,
	) {
		Self::update_process_data_referents_for_location(data, location);
	}

	fn update_value_data_referents_for_location<'a>(
		&'a self,
		data: &'a mut tg::value::Data,
		location: &'a tg::Location,
	) {
		Self::update_value_data_referents_for_location(data, location);
	}
}

/// Create one capture entry per root, so that each entry's size is bounded by one root.
fn enqueue_capture_args(
	principal: tg::Principal,
	resource: tg::Id,
	version: Option<String>,
	mut roots: Vec<tg::Referent<tg::Id>>,
) -> Vec<tangram_index::capture::enqueue::Arg> {
	// Clone the shared fields for every root but the last, which takes them.
	let Some(last) = roots.pop() else {
		return Vec::new();
	};
	let mut args = roots
		.into_iter()
		.map(|root| tangram_index::capture::enqueue::Arg {
			id: uuid::Uuid::now_v7().as_bytes().to_vec(),
			principal: principal.clone(),
			resource: resource.clone(),
			roots: vec![root],
			version: version.clone(),
		})
		.collect::<Vec<_>>();
	let arg = tangram_index::capture::enqueue::Arg {
		id: uuid::Uuid::now_v7().as_bytes().to_vec(),
		principal,
		resource,
		roots: vec![last],
		version,
	};
	args.push(arg);

	args
}
