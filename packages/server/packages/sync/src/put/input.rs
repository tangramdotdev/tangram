use {
	crate::{Component, put::State},
	futures::{
		StreamExt as _,
		stream::{BoxStream, FuturesUnordered},
	},
	std::collections::{BTreeMap, VecDeque},
	tangram_client::prelude::*,
	tangram_server_core::{Session, sync::Submission},
};

/// The messages of a subject that wait until this side finds the children of the nodes that the peer has.
#[derive(Default)]
struct Blocked {
	lookups: usize,
	messages: VecDeque<tg::sync::GetMessage>,
}

impl Component {
	#[tracing::instrument(level = "trace", name = "input", ret, skip_all)]
	pub(super) async fn sync_put_input_task(
		&self,
		session: &Session,
		state: &State,
		mut submissions: Option<tokio::sync::mpsc::Receiver<Submission>>,
		mut stream: BoxStream<'static, tg::sync::GetMessage>,
	) -> tg::Result<()> {
		let mut blocked = BTreeMap::<Option<tg::authorization::Subject>, Blocked>::new();
		let mut cleaning = false;
		let has_submissions = submissions.is_some();
		let mut lookups = FuturesUnordered::new();

		let mut ready = VecDeque::new();
		loop {
			let message = if let Some(message) = ready.pop_front() {
				message
			} else {
				tokio::select! {
					() = tokio::task::yield_now(), if cleaning => {
						cleaning = state.clean_scopes(session.server.clock.unix_timestamp()).0;
						continue;
					},
					Some(subject) = lookups.next() => {
						let entry = blocked.get_mut(&subject).unwrap();
						entry.lookups -= 1;
						if entry.lookups == 0 {
							ready = blocked.remove(&subject).unwrap().messages;
						}
						continue;
					},
					submission = async { submissions.as_mut().unwrap().recv().await }, if submissions.is_some() => {
						let message = if let Some(submission) = submission {
							state.submit(submission)?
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

			// A message can depend on a lookup in progress.
			if !blocked.is_empty()
				&& let Some(subject) = state.unknown_subject(&message)
				&& let Some(entry) = blocked.get_mut(subject)
			{
				if ready.is_empty() || subject.is_some() {
					entry.messages.push_back(message);
				} else {
					// Keep the remaining messages in order without rescanning them for every lookup.
					ready.push_front(message);
					debug_assert!(entry.messages.is_empty());
					entry.messages = std::mem::take(&mut ready);
				}
				continue;
			}

			match message {
				tg::sync::GetMessage::Node(message) => {
					tangram_server_core::checkpoint!(session.server, "sync.put.input.node").await;
					tracing::trace!(selector = %message.selector, "received get node");
					let valid = if message.subject.is_some() {
						state.restricted
							&& matches!(&message.selector, tg::Selector::Id(id) if crate::names_subject(id))
					} else {
						!has_submissions
					};
					if !valid {
						return Err(tg::error!("unexpected sync subject or selector"));
					}
					match message.selector.clone() {
						tg::Selector::Id(id) => {
							let subject = message.subject.clone();
							if !state.enqueue_requested(id.clone(), message)? {
								let missing = tg::sync::PutMissingMessage {
									ancestors: Vec::new(),
									selector: tg::Selector::Id(id),
									subject,
								};
								state
									.sender
									.send(Ok(tg::sync::PutMessage::Missing(missing)))
									.await
									.map_err(|_| tg::error!("the sync closed"))?;
							}
						},
						tg::Selector::Specifier(specifier) => {
							if state.restricted {
								tracing::trace!(%specifier, "ignoring a specifier that is not in scope");
								continue;
							}
							let inserted = state.graph.lock().unwrap().insert_remote_selector(
								message.descendants,
								message.eager,
								message.process,
								specifier.clone(),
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

				tg::sync::GetMessage::Available(message) => {
					let (id, subject, availability) = match message {
						tg::sync::GetAvailableMessage::Object(message) => {
							let availability = tg::Availability::Object(message.availability);
							(tg::Id::from(message.id), message.subject, availability)
						},
						tg::sync::GetAvailableMessage::Process(message) => {
							let availability = tg::Availability::Process(message.availability);
							(message.id.into(), message.subject, availability)
						},
					};
					tracing::trace!(%id, "received available");
					if has_submissions && subject.is_none() {
						continue;
					}
					let (available, in_scope) = {
						let mut graph = state.graph.lock().unwrap();
						let available = if let Some(subject) = &subject {
							match &availability {
								tg::Availability::Object(availability) => availability.subtree,
								tg::Availability::Process(availability) => {
									let goal = graph.remote_process_goal(&id, subject);
									crate::Graph::process_available(availability, &goal)
								},
							}
						} else {
							graph.update_node_remote_available(&id, &availability);
							graph.node_remote_available(&id)
						};
						let in_scope = !state.restricted
							|| graph.in_scope(&id, subject.as_ref().unwrap_or(&state.subject));

						(available, in_scope)
					};
					if subject.is_none() {
						state.remote_notify.notify_waiters();
						state.queue.close_if_end();
					}

					// The peer asks for the children that it needs, so find them first. An eager sync finds every child in any case.
					if available || !in_scope || (state.restricted && state.arg.eager) {
						continue;
					}
					let (sender, receiver) = tokio::sync::oneshot::channel();
					let node = super::queue::Node {
						completion: Some(sender),
						descendants: false,
						send: false,
						subject: subject.clone(),
						..super::queue::Node::new(id, false)
					};
					state.queue.enqueue(node)?;
					blocked.entry(subject.clone()).or_default().lookups += 1;
					lookups.push(async move {
						receiver.await.ok();
						subject
					});
				},

				tg::sync::GetMessage::Output(_) | tg::sync::GetMessage::Progress(_) => (),

				tg::sync::GetMessage::Root(result) => {
					// Only locally submitted roots have a waiting completion sender.
					if !has_submissions {
						if let Some(error) = result.error {
							return Err(tg::Error::try_from(error)?);
						}
						continue;
					}
					state.complete(result)?;

					// Revoke the old scope before accepting another request. Reclaim the nodes as the input drains.
					loop {
						let (more, releasing) =
							state.clean_scopes(session.server.clock.unix_timestamp());
						if !releasing {
							cleaning = more;
							break;
						}
						tokio::task::yield_now().await;
					}
				},
				tg::sync::GetMessage::Prioritize(message) => {
					let order = (message.priority, message.kind);
					let subject = has_submissions.then_some(&message.subject);
					state.prioritize(&message.id, subject, order);
				},
				tg::sync::GetMessage::RetryObject(arg) => {
					let limit = session
						.server
						.config
						.verification
						.permissions
						.max_ancestor_hints;
					if state.restricted || arg.ancestors.is_empty() || arg.ancestors.len() > limit {
						return Err(tg::error!("invalid object retry"));
					}
					let id = tg::Id::from(arg.node.clone());
					let (descendants, eager) = state.graph.lock().unwrap().retry_object(arg)?;
					let node = super::queue::Node {
						descendants,
						..super::queue::Node::new(id, eager)
					};
					state.queue.enqueue(node)?;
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

impl State {
	/// Get the subject of a message whose node this side does not know through a parent, or none if it does.
	fn unknown_subject<'a>(
		&self,
		message: &'a tg::sync::GetMessage,
	) -> Option<&'a Option<tg::authorization::Subject>> {
		let (id, subject) = match message {
			tg::sync::GetMessage::Available(tg::sync::GetAvailableMessage::Object(node))
				if !node.availability.subtree =>
			{
				(node.id.clone().into(), &node.subject)
			},
			tg::sync::GetMessage::Available(tg::sync::GetAvailableMessage::Process(node)) => {
				(node.id.clone().into(), &node.subject)
			},
			tg::sync::GetMessage::Node(node) => {
				let tg::Selector::Id(id) = &node.selector else {
					return None;
				};
				(id.clone(), &node.subject)
			},
			_ => return None,
		};
		if !crate::names_subject(&id) {
			return None;
		}
		let graph = self.graph.lock().unwrap();
		let known = if let Some(subject) = subject {
			graph.in_scope(&id, subject)
		} else {
			let goal = graph.remote_process_goal(&id, &self.subject);
			let required = Component::sync_put_goal_permissions(&id, &goal);
			graph.local_permissions(&id).contains(required)
		};
		(!known).then_some(subject)
	}
}
