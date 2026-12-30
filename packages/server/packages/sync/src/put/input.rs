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

#[derive(Default)]
struct Pending {
	lookups: usize,
	requests: VecDeque<tg::sync::GetMessage>,
}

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
		let has_submissions = submissions.is_some();
		let mut lookups = FuturesUnordered::new();
		let mut pending = BTreeMap::<Option<tg::authorization::Subject>, Pending>::new();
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
						let entry = pending.get_mut(&subject).unwrap();
						entry.lookups -= 1;
						if entry.lookups == 0 {
							ready = pending.remove(&subject).unwrap().requests;
						}
						continue;
					},
					submission = async { submissions.as_mut().unwrap().1.recv().await }, if submissions.is_some() => {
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

			// A request can arrive while the store is discovering the children of a cached node.
			if !pending.is_empty()
				&& let Some(subject) = state.waiting_for_parent(&message)
				&& let Some(entry) = pending.get_mut(subject)
			{
				if ready.is_empty() || subject.is_some() {
					entry.requests.push_back(message);
				} else {
					// Keep the remaining requests in order without rescanning them for every skipped ancestor.
					ready.push_front(message);
					debug_assert!(entry.requests.is_empty());
					entry.requests = std::mem::take(&mut ready);
				}
				continue;
			}

			match message {
				tg::sync::GetMessage::Node(message) => {
					tangram_server_core::checkpoint!(session.server, "sync.put.input.node").await;
					tracing::trace!(selector = %message.selector, "received get node");
					if (has_submissions && message.subject.is_none())
						|| (message.subject.is_some()
							&& !has_submissions
							&& state.arg.put.is_empty())
						|| message.subject.is_some()
							&& !matches!(&message.selector,tg::Selector::Id(id) if id.kind().is_object())
					{
						return Err(tg::error!("unexpected sync subject or selector"));
					}
					match message.selector.clone() {
						tg::Selector::Id(id) => {
							let scope = state.try_scope(&id, message.subject.as_ref());
							if (has_submissions || !state.arg.put.is_empty()) && scope.is_none() {
								if has_submissions || message.subject.is_some() {
									let missing = tg::sync::PutMissingMessage {
										ancestors: Vec::new(),
										selector: tg::Selector::Id(id),
										subject: message.subject,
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

								// Keep a lazy request until its node is included, because the peer sends each request once.
								if state.arg.eager || state.try_defer(&id, &message)? {
									continue;
								}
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
					if !message.availability.subtree {
						let subject = message.subject;
						if subject.is_some() {
							if state
								.try_scope(&message.id.clone().into(), subject.as_ref())
								.is_none()
							{
								continue;
							}
						} else if has_submissions || !state.arg.put.is_empty() {
							continue;
						}
						let (sender, receiver) = tokio::sync::oneshot::channel();
						state.queue.enqueue_object_request(
							message.id,
							subject.clone(),
							None,
							Some(sender),
						)?;
						pending.entry(subject.clone()).or_default().lookups += 1;
						lookups.push(async move {
							receiver.await.ok();
							subject
						});
						continue;
					}
					if has_submissions || message.subject.is_some() {
						continue;
					}
					state.graph.lock().unwrap().update_object_remote(
						false,
						&message.id,
						None,
						None,
						Some(&message.availability),
					);
					state.remote_notify.notify_waiters();
					state.queue.close_if_end();
				},

				tg::sync::GetMessage::Available(tg::sync::GetAvailableMessage::Process(
					message,
				)) => {
					if has_submissions {
						continue;
					}
					tracing::trace!(id = %message.id, "received available process");
					state.graph.lock().unwrap().update_process_remote(
						false,
						&message.id,
						None,
						Some(&message.availability),
					);
					state.remote_notify.notify_waiters();
					state.queue.close_if_end();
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
							state.clean_pushes(session.server.clock.unix_timestamp());
						if !releasing {
							cleaning = more;
							break;
						}
						tokio::task::yield_now().await;
					}
				},
				tg::sync::GetMessage::Prioritize(message) if has_submissions => {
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
				tg::sync::GetMessage::RetryObject(arg) => {
					let limit = session
						.server
						.config
						.verification
						.permissions
						.max_ancestor_hints;
					if has_submissions
						|| !state.arg.put.is_empty()
						|| arg.ancestors.is_empty()
						|| arg.ancestors.len() > limit
					{
						return Err(tg::error!("invalid object retry"));
					}
					let id = tg::Id::from(arg.node.clone());
					let (descendants, eager) = state.graph.lock().unwrap().retry_object(arg)?;
					state
						.queue
						.enqueue_with_descendants(descendants, eager, id)?;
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
	fn waiting_for_parent<'a>(
		&self,
		message: &'a tg::sync::GetMessage,
	) -> Option<&'a Option<tg::authorization::Subject>> {
		let (id, subject) = match message {
			tg::sync::GetMessage::Available(tg::sync::GetAvailableMessage::Object(node))
				if !node.availability.subtree =>
			{
				(node.id.clone(), &node.subject)
			},
			tg::sync::GetMessage::Node(node) => {
				let tg::Selector::Id(id) = &node.selector else {
					return None;
				};
				(tg::object::Id::try_from(id.clone()).ok()?, &node.subject)
			},
			_ => return None,
		};
		let discovered = if let Some(subject) = subject {
			self.try_scope(&id.into(), Some(subject)).is_some()
		} else {
			self.graph
				.lock()
				.unwrap()
				.object_local_permissions(&id)
				.contains(Component::sync_put_object_permissions())
		};
		(!discovered).then_some(subject)
	}
}
