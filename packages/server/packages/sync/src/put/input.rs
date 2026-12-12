use {
	crate::{Component, put::State},
	futures::{StreamExt as _, stream::BoxStream},
	tangram_client::prelude::*,
	tangram_server_core::Session,
};

impl Component {
	#[tracing::instrument(level = "trace", name = "input", ret, skip_all)]
	pub(super) async fn sync_put_input_task(
		&self,
		session: &Session,
		state: &State,
		mut submissions: Option<crate::Submissions>,
		mut stream: BoxStream<'static, tg::sync::GetMessage>,
	) -> tg::Result<()> {
		let mut early = std::collections::BTreeSet::new();
		let scoped = submissions.is_some();
		loop {
			let message = tokio::select! {
				submission = async { submissions.as_mut().unwrap().1.recv().await }, if submissions.is_some() => {
					let message = if let Some(submission) = submission {
						state.submit(&submissions.as_ref().unwrap().0, submission)?
					} else {
						submissions = None;
						tg::sync::PutMessage::EndRoots
					};
					state.sender.send(Ok(message)).await.map_err(|_| tg::error!("the sync closed"))?;
					continue;
				},
				message = stream.next() => {
					let Some(message) = message else { break };
					message
				},
			};
			if scoped && matches!(message, tg::sync::GetMessage::Available(_)) {
				continue;
			}

			match message {
				tg::sync::GetMessage::Node(message) => {
					tangram_server_core::checkpoint!(session.server, "sync.put.input.node").await;
					tracing::trace!(selector = %message.selector, "received get node");
					if scoped != message.subject.is_some()
						|| scoped
							&& !matches!(&message.selector,tg::Selector::Id(id) if id.kind().is_object())
					{
						return Err(tg::error!("unexpected sync subject or selector"));
					}
					match message.selector {
						tg::Selector::Id(id) => {
							let key = (id.clone(), message.subject.clone());
							if (scoped || !state.arg.put.is_empty())
								&& !state.roots.lock().unwrap().scopes.contains_key(&key)
							{
								if scoped {
									let missing = tg::sync::PutMissingMessage {
										selector: tg::Selector::Id(id),
										subject: message.subject,
										tokens: Vec::new(),
									};
									state
										.sender
										.send(Ok(tg::sync::PutMessage::Missing(missing)))
										.await
										.map_err(|_| tg::error!("the sync closed"))?;
									continue;
								}
								if message.priority.is_high()
									&& early.len() < 65_536
									&& early.insert(id.clone())
								{
									state.queue.promote(&id, (message.priority, message.kind));
								}
								continue;
							}
							if message.priority.is_high() {
								state.queue.promote(&id, (message.priority, message.kind));
							}
							let eager =
								message.eager || (!state.arg.put.is_empty() && state.arg.eager);
							state.queue.enqueue_root(
								message.descendants,
								eager,
								id,
								message.tokens.local_entry(),
								message.subject,
								message.kind,
							)?;
						},
						tg::Selector::Specifier(specifier) => {
							if !state.arg.put.is_empty() {
								tracing::trace!(%specifier, "ignoring get specifier outside push scope");
								continue;
							}
							let inserted = state.graph.lock().unwrap().insert_remote_selector(
								message.descendants,
								message.eager,
								specifier.clone(),
								message.tokens.local_entry(),
							);
							if inserted {
								let node = super::resolve::Node { specifier };
								state.resolve_sender.send(node).await.map_err(|_| {
									tg::error!("failed to send the specifier to the resolve task")
								})?;
							}
						},
					}
				},

				tg::sync::GetMessage::Available(tg::sync::GetAvailableMessage::Object(message)) => {
					tracing::trace!(id = %message.id, "received available object");
					state.graph.lock().unwrap().update_object_remote(
						false,
						&message.id,
						None,
						None,
						Some(&tg::object::Availability { subtree: true }),
					);
					state.remote_notify.notify_waiters();
					state.queue.close_if_end();
				},

				tg::sync::GetMessage::Available(tg::sync::GetAvailableMessage::Process(
					message,
				)) => {
					tracing::trace!(id = %message.id, "received available process");
					let id = message.id;
					let availability = tg::process::Availability {
						node_command_objects: message.node_command_available,
						node_error_objects: message.node_error_available,
						node_log_objects: message.node_log_available,
						node_output_objects: message.node_output_available,
						subtree: message.subtree_available,
						subtree_command_objects: message.subtree_command_available,
						subtree_error_objects: message.subtree_error_available,
						subtree_log_objects: message.subtree_log_available,
						subtree_output_objects: message.subtree_output_available,
					};
					state.graph.lock().unwrap().update_process_remote(
						false,
						&id,
						None,
						Some(&availability),
					);
					state.remote_notify.notify_waiters();
					state.queue.close_if_end();
				},

				tg::sync::GetMessage::Output(_) | tg::sync::GetMessage::Progress(_) => (),

				tg::sync::GetMessage::Root(result) => {
					state.roots.lock().unwrap().complete(result, &state.queue)?;
				},
				tg::sync::GetMessage::Prioritize(message) if scoped => {
					if state.roots.lock().unwrap().prioritize(
						(message.id.clone().try_into()?, message.subject),
						message.priority,
					) {
						state
							.queue
							.promote(&message.id, (message.priority, message.kind));
					}
				},
				tg::sync::GetMessage::Prioritize(_) => {
					return Err(tg::error!("unexpected sync root"));
				},
				tg::sync::GetMessage::End => {
					if submissions.is_some() || !state.roots.lock().unwrap().is_empty() {
						return Err(tg::error!("unfinished sync roots"));
					}
					tracing::trace!("received end");
					state.graph.lock().unwrap().mark_get_end_received();
					state.resolve_sender.close();
					let end = state.queue.close_if_end();
					tangram_server_core::checkpoint!(session.server, "sync.put.input.end", end)
						.await;
					return Ok(());
				},
			}
		}

		Err(tg::error!("failed to receive the get end message"))
	}
}
