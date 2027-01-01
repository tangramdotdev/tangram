use {
	crate::{Component, graph::Graph, put::State},
	futures::{StreamExt as _, stream::BoxStream},
	std::collections::{BTreeMap, VecDeque},
	tangram_client::{authorization::Subject, prelude::*},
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
		lookups: async_channel::Receiver<Option<Subject>>,
		mut submissions: Option<tokio::sync::mpsc::Receiver<Submission>>,
		mut stream: BoxStream<'static, tg::sync::GetMessage>,
	) -> tg::Result<()> {
		let mut blocked = BTreeMap::<Option<Subject>, Blocked>::new();
		let mut cleaning = false;

		// The senders that complete the submitted roots.
		let mut completions = BTreeMap::new();

		let has_submissions = submissions.is_some();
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
					Ok(subject) = lookups.recv() => {
						let entry = blocked.get_mut(&subject).unwrap();
						entry.lookups -= 1;
						if entry.lookups == 0 {
							ready = blocked.remove(&subject).unwrap().messages;
						}
						continue;
					},
					submission = async { submissions.as_mut().unwrap().recv().await }, if submissions.is_some() => {
						let message = if let Some(Submission { completion, mut root }) = submission {
							let ancestors = std::mem::take(&mut root.node.ancestors);
							let mut root = crate::root::submitted(root, 0);
							state.queue.update(|graph| graph.insert_remote_root(&mut root, &ancestors, true));
							completions.insert(root.sequence, completion);
							tg::sync::PutMessage::Root(root)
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
							let in_scope = state.queue.update(|graph| {
								graph.update_node_remote_requested(id.clone(), message)
							})?;
							if !in_scope {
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
							state
								.queue
								.update(|graph| graph.insert_remote_selector(specifier, &message));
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
					let lookup = state.queue.update(|graph| {
						graph.update_node_remote_available(&id, subject.as_ref(), &availability)
					});
					if lookup {
						blocked.entry(subject).or_default().lookups += 1;
					}
				},

				tg::sync::GetMessage::Output(_) | tg::sync::GetMessage::Progress(_) => (),

				tg::sync::GetMessage::Root(result) => {
					let sequence = result.sequence;
					let result = match result.error {
						None => Ok(()),
						Some(error) => Err(tg::Error::try_from(error)?),
					};

					// Only the submitted roots have a sender.
					if !has_submissions {
						result?;
						continue;
					}
					let finished = state
						.queue
						.update(|graph| graph.finish_remote_root(sequence));
					if !finished {
						return Err(tg::error!("unknown root result"));
					}
					if let Some(completion) = completions.remove(&sequence) {
						completion.send(result).ok();
					}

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
					state
						.queue
						.update(|graph| graph.prioritize_remote(&message.id, subject, order));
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
					state.queue.update(|graph| graph.retry_object(arg))?;
				},
				tg::sync::GetMessage::End => {
					if submissions.is_some() || state.graph.lock().unwrap().has_remote_roots() {
						return Err(tg::error!("unfinished sync roots"));
					}
					tracing::trace!("received end");
					let end = state.queue.update(|graph| {
						graph.end_remote_input();
						graph.end_remote()
					});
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
	/// Drop the nodes that no root needs any more. Return whether there are more, and whether any of them are still in scope.
	fn clean_scopes(&self, now: i64) -> (bool, bool) {
		self.queue.update(|graph| {
			let cleaning = graph.clean(now, 1024, 512);
			(cleaning, graph.releasing_scopes())
		})
	}

	/// Get the subject of a message whose node this side does not know through a parent, or none if it does.
	fn unknown_subject<'a>(
		&self,
		message: &'a tg::sync::GetMessage,
	) -> Option<&'a Option<Subject>> {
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
			let required = Graph::permissions_for_goal(&id, &goal);
			graph.local_permissions(&id).contains(required)
		};
		(!known).then_some(subject)
	}
}
