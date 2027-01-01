use {
	crate::{Component, put::State},
	futures::{StreamExt as _, TryStreamExt as _},
	std::sync::Arc,
	tangram_client::prelude::*,
	tangram_server_core::Session,
};

impl Component {
	pub(super) async fn sync_put_resolve(
		&self,
		session: &Session,
		state: Arc<State>,
		receiver: async_channel::Receiver<tg::Specifier>,
	) -> tg::Result<()> {
		let batch_size = session.server.config.sync.put.resolve.batch_size;
		let batch_timeout = session.server.config.sync.put.resolve.batch_timeout;
		tokio_stream::StreamExt::chunks_timeout(receiver, batch_size, batch_timeout)
			.map(Ok)
			.try_for_each(|specifiers| {
				let state = state.clone();
				async move {
					self.sync_put_resolve_batch(session, &state, specifiers)
						.await
				}
			})
			.await?;

		Ok(())
	}

	async fn sync_put_resolve_batch(
		&self,
		session: &Session,
		state: &State,
		specifiers: Vec<tg::Specifier>,
	) -> tg::Result<()> {
		// Resolve the specifiers through the index.
		let outputs = session
			.server
			.components
			.node
			.try_get_ids_for_specifiers_from_index(session, &specifiers)
			.await?;

		// Route resolved specifiers and report missing specifiers.
		for (specifier, output) in std::iter::zip(specifiers, outputs) {
			let missing = output.is_none();
			state
				.queue
				.update(|graph| graph.resolve_remote_selector(&specifier, output))?;
			if missing {
				let selector = tg::Selector::Specifier(specifier);
				let message = tg::sync::PutMessage::Missing(tg::sync::PutMissingMessage {
					ancestors: Vec::new(),
					subject: None,
					selector,
				});
				state.sender.send(Ok(message)).await.ok();
			}
		}

		Ok(())
	}
}
