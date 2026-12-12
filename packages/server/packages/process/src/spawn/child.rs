use {
	crate::Component, std::collections::BTreeSet, tangram_client::prelude::*,
	tangram_server_core::Session,
};

pub(super) struct AddProcessChildArg<'a> {
	pub cached: bool,
	pub child: &'a tg::process::Id,
	pub command: &'a tg::command::Id,
	pub lease: Option<&'a tg::process::Lease>,
	pub linked: bool,
	pub location: Option<&'a tg::Location>,
	pub options: &'a tg::referent::Options,
	pub outcome: Option<&'a tg::process::outcome::Data>,
	pub parent: &'a tg::process::Id,
	pub tokens: &'a tg::authorization::Tokens,
}

/// The parent of a child that a spawn indexes, whose data the parent's holder writes with the child, numbered by the parent's boot.
struct IndexProcessChildParent {
	boot: u64,
	data: tg::process::Data,
	location: tg::Location,
	sequence: u64,
}

impl Component {
	pub(super) async fn add_process_child(
		&self,
		session: &Session,
		arg: AddProcessChildArg<'_>,
	) -> tg::Result<()> {
		let child = arg.child.clone();
		let command = arg.command.clone();
		let parent = arg.parent.clone();
		let mut options = arg.options.clone();
		options.location = arg.location.cloned();
		options.tokens = arg.tokens.clone();
		let data = tg::process::data::Child {
			cached: arg.cached,
			process: tg::Referent::new(child.clone(), options),
		};
		let Some(parent_sandbox) = session
			.server
			.components
			.runner
			.state()
			.try_get_process_sandbox(&parent)
		else {
			if !arg.linked {
				self.index_process_child(session, &parent, &data, &command, None, arg.outcome)
					.await?;
			}
			return Ok(());
		};
		let parent_sandbox = session
			.server
			.components
			.runner
			.state()
			.try_get_held_boot(&parent_sandbox)
			.ok_or_else(|| {
				tg::error!("the runner does not hold the boot of the parent's sandbox")
			})?;
		let mut parent_process = parent_sandbox
			.processes
			.get_mut(&parent)
			.ok_or_else(|| tg::error!("the parent process was not found"))?;
		if parent_process.data.status.is_finished() {
			return Err(tg::error!("the parent process was finished"));
		}
		if parent_process.children.contains_key(&child) {
			let lease = arg.lease.copied();
			let location = arg.location.cloned().map(Into::into);
			drop(parent_process);
			drop(parent_sandbox);
			if let Some(lease) = lease {
				let arg = tg::process::cancel::Arg { lease, location };
				session
					.cancel_process(&tg::Either::Right(child.clone()), arg)
					.await
					.map_err(
						|error| tg::error!(!error, %child, "failed to release a duplicate child lease"),
					)?;
			}

			return Ok(());
		}
		let child_state = crate::Child {
			data: data.clone(),
			lease: arg.lease.copied(),
			location: arg.location.cloned().map(Into::into),
		};
		parent_process.children.insert(child.clone(), child_state);
		parent_process.changed.send_replace(());
		let parent_data = parent_process.data.clone();
		let parent_location = parent_sandbox.location.clone();
		let parent_boot = parent_sandbox.boot.clone();
		let control = parent_process.control.clone();
		drop(parent_process);
		drop(parent_sandbox);

		// Notify the server that the child was spawned.
		control
			.send(tg::process::control::ClientMessage::Notification(
				tg::process::control::ClientNotification::ChildSpawned,
			))
			.await
			.map_err(
				|error| tg::error!(!error, %parent, "failed to send the child spawned notification"),
			)?;

		// Index the child, with the parent's data numbered by the parent's boot, which the runner holds, and without the parent's data if the runner abandoned the boot.
		let parent_entry = parent_boot.next().map(|sequence| IndexProcessChildParent {
			boot: parent_boot.number,
			data: parent_data,
			location: parent_location,
			sequence,
		});
		self.index_process_child(session, &parent, &data, &command, parent_entry, arg.outcome)
			.await?;

		Ok(())
	}

	async fn index_process_child(
		&self,
		session: &Session,
		parent: &tg::process::Id,
		child: &tg::process::data::Child,
		command: &tg::command::Id,
		parent_data: Option<IndexProcessChildParent>,
		outcome: Option<&tg::process::outcome::Data>,
	) -> tg::Result<()> {
		let (error_objects, output_objects) = if child.cached {
			match outcome {
				Some(outcome) => (
					Some(Self::index_process_child_error_objects(outcome.error.as_ref()).into()),
					Some(Self::index_process_child_output_objects(outcome.output.as_ref()).into()),
				),
				None => (None, None),
			}
		} else {
			(None, None)
		};
		let now = session.server.clock.unix_timestamp();
		let child_id = &child.process.node;
		let parent_arg = parent_data
			.map(|parent_data| -> tg::Result<_> {
				let IndexProcessChildParent {
					boot,
					data: parent_data,
					location,
					sequence,
				} = parent_data;
				let parent_data = parent_data.without_location_and_tokens_except_sync();
				Ok(tangram_index::process::put::Arg {
					account: None,
					boot: Some(boot),
					cached: false,
					captures: tangram_index::capture::Captures::default(),
					children: None,
					command: Some(
						parent_data
							.command
							.objects()
							.into_iter()
							.map(|object| object.node)
							.collect(),
					),
					command_id: parent_data.command.command_id()?.into(),
					data: Some(parent_data.clone()),
					error: None,
					id: parent.clone(),
					location: Some(location),
					log: None,
					metadata: tg::process::Metadata::default(),
					options: tg::referent::Options::default(),
					output: None,
					parent: None,
					permissions: Vec::new(),
					principal: tg::Principal::Process(parent.clone()),
					sandbox: None,
					sequence,
					storage: tg::process::storage::Set::NODE,
					strict: false,
					time_to_touch: session.server.config.process.time_to_touch,
					touched_at: now,
				})
			})
			.transpose()?;
		let account = session
			.server
			.components
			.usage
			.usage_account(session, &session.context.principal)
			.await?;
		let child_arg = tangram_index::process::put::Arg {
			account,
			boot: None,
			cached: child.cached,
			captures: tangram_index::capture::Captures::default(),
			children: None,
			command: None,
			command_id: command.clone().into(),
			data: None,
			error: error_objects,
			id: child_id.clone(),
			location: child.process.options.location.clone(),
			log: None,
			metadata: tg::process::Metadata::default(),
			options: child.process.options.clone(),
			output: output_objects,
			parent: Some(parent.clone()),
			permissions: Vec::new(),
			principal: session.context.principal.clone(),
			sandbox: None,
			sequence: 0,
			storage: tg::process::storage::Set::NODE,
			strict: false,
			time_to_touch: session.server.config.process.time_to_touch,
			touched_at: now,
		};
		let mut writes = Vec::with_capacity(3);
		if let Some(parent_arg) = parent_arg {
			writes.push(tangram_index::Write::PutProcess(Box::new(parent_arg)));
		}
		writes.push(tangram_index::Write::PutProcess(Box::new(child_arg)));
		let arg = tangram_index::write::Arg { writes };
		session
			.server
			.components
			.indexer
			.enqueue(
				&session.server,
				tangram_server_core::indexer::EnqueueArg::with_index(arg),
			)
			.await
			.map_err(|error| tg::error!(!error, "failed to index the process child"))?;

		Ok(())
	}

	fn index_process_child_error_objects(
		error: Option<&tg::Either<tg::error::Data, tg::Referent<tg::error::Id>>>,
	) -> Option<Vec<tg::object::Id>> {
		error.map(|error| match error {
			tg::Either::Left(data) => {
				let mut objects = BTreeSet::new();
				data.children(&mut objects);
				objects.into_iter().collect()
			},
			tg::Either::Right(error) => vec![error.node.clone().into()],
		})
	}

	fn index_process_child_output_objects(
		output: Option<&tg::value::Data>,
	) -> Option<Vec<tg::object::Id>> {
		let output = output?;
		let mut objects = BTreeSet::new();
		output.children(&mut objects);
		let objects = objects.into_iter().collect();

		Some(objects)
	}
}
