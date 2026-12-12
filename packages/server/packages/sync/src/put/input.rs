use {
	crate::{Component, put::State},
	futures::{
		StreamExt as _,
		stream::{BoxStream, FuturesUnordered},
	},
	std::collections::{BTreeMap, VecDeque},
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
		let mut cleaning = false;
		let mut early = std::collections::BTreeSet::new();
		let scoped = submissions.is_some();
		let mut lookups = FuturesUnordered::new();
		let mut pending =
			BTreeMap::<tg::authorization::Subject, (usize, Vec<tg::sync::GetMessage>)>::new();
		let mut ready = VecDeque::new();
		loop {
			let message = if let Some(message) = ready.pop_front() {
				message
			} else {
				tokio::select! {
					() = tokio::task::yield_now(), if cleaning => {
						cleaning = state.clean_pushes(session.server.clock.unix_timestamp()).0;
						continue;
					},
					Some(subject) = lookups.next() => {
						let (count, _) = pending.get_mut(&subject).unwrap();
						*count -= 1;
						if *count == 0 {
							ready.extend(pending.remove(&subject).unwrap().1);
						}
						continue;
					},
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
				}
			};

			// A request can arrive while the store is discovering the children of a cached node.
			let key = match &message {
				tg::sync::GetMessage::Available(tg::sync::GetAvailableMessage::Object(node))
					if node.node_only =>
				{
					node.subject
						.as_ref()
						.map(|subject| (tg::Id::from(node.id.clone()), subject))
				},
				tg::sync::GetMessage::Node(node) => match (&node.selector, &node.subject) {
					(tg::Selector::Id(id), Some(subject)) => Some((id.clone(), subject)),
					_ => None,
				},
				_ => None,
			};
			if let Some((id, subject)) = key
				&& let Some((_, requests)) = pending.get_mut(subject)
				&& state.try_scope(&id, Some(subject)).is_none()
			{
				requests.push(message);
				continue;
			}

			match message {
				tg::sync::GetMessage::Node(message) => {
					tangram_server_core::checkpoint!(session.server, "sync.put.input.node").await;
					tracing::trace!(selector = %message.selector, "received get node");
					if (scoped && message.subject.is_none())
						|| (message.subject.is_some() && !scoped && state.arg.put.is_empty())
						|| message.subject.is_some()
							&& !matches!(&message.selector,tg::Selector::Id(id) if id.kind().is_object())
					{
						return Err(tg::error!("unexpected sync subject or selector"));
					}
					match message.selector {
						tg::Selector::Id(id) => {
							let scope = state.try_scope(&id, message.subject.as_ref());
							if (scoped || !state.arg.put.is_empty()) && scope.is_none() {
								if scoped || message.subject.is_some() {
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
							// A peer may request descendants only within the goals of an explicit put.
							if state.arg.put.is_empty() && message.descendants {
								state
									.graph
									.lock()
									.unwrap()
									.require_remote_process(&id, &message.process);
							}
							let eager =
								message.eager || (!state.arg.put.is_empty() && state.arg.eager);
							state.queue.enqueue_root(
								message.descendants && scope.unwrap_or(true),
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
								message.process,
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
					if message.node_only {
						let Some(subject) = message.subject else {
							continue;
						};
						if state
							.try_scope(&message.id.clone().into(), Some(&subject))
							.is_none()
						{
							continue;
						}
						let (sender, receiver) = tokio::sync::oneshot::channel();
						state.queue.enqueue_object_request(
							message.id,
							subject.clone(),
							None,
							Some(sender),
						)?;
						pending.entry(subject.clone()).or_default().0 += 1;
						lookups.push(async move {
							receiver.await.ok();
							subject
						});
						continue;
					}
					if scoped || message.subject.is_some() {
						continue;
					}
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
					if scoped {
						continue;
					}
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
					// Only locally submitted roots have a waiting completion sender.
					if !scoped {
						if let Some(error) = result.error {
							return Err(tg::Error::try_from(error)?);
						}
						continue;
					}
					state.complete(result)?;

					// Revoke the old scope before accepting another request. Reclaim the nodes as the input drains.
					loop {
						let (more, releasing) =
							state.clean_pushes(session.server.clock.unix_timestamp());
						if !releasing {
							cleaning = more;
							break;
						}
						tokio::task::yield_now().await;
					}
				},
				tg::sync::GetMessage::Prioritize(message) if scoped => {
					if state.prioritize(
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
