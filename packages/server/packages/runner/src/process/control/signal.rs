use {
	crate::Component, futures::TryFutureExt as _, std::sync::Arc, tangram_client::prelude::*,
	tangram_futures::task::Task, tangram_server_process_core::control::local::Responder,
	tracing::Instrument as _,
};

pub(super) struct RunProcessControlSignalTaskArg {
	pub(super) receiver: tokio::sync::mpsc::Receiver<(
		String,
		tg::process::control::SignalServerRequestArg,
		Responder,
	)>,
	pub(super) sandbox: tangram_sandbox::Sandbox,
	pub(super) sandbox_process: tokio::sync::watch::Receiver<Option<Arc<tangram_sandbox::Process>>>,
}

impl Component {
	pub(super) fn spawn_process_control_signal_task(
		&self,
		arg: RunProcessControlSignalTaskArg,
	) -> Task<tg::Result<()>> {
		let component = self.clone();
		Task::spawn(move |_| {
			async move { component.run_process_control_signal_task(arg).await }
				.inspect_err(
					|error| tracing::error!(error = %error.trace(), "the process control signal task failed"),
				)
				.in_current_span()
		})
	}

	async fn run_process_control_signal_task(
		&self,
		arg: RunProcessControlSignalTaskArg,
	) -> tg::Result<()> {
		let RunProcessControlSignalTaskArg {
			mut receiver,
			sandbox,
			mut sandbox_process,
		} = arg;

		let sandbox_process = sandbox_process
			.wait_for(Option::is_some)
			.await
			.ok()
			.and_then(|sandbox_process| sandbox_process.as_ref().cloned());

		while let Some((id, request, sender)) = receiver.recv().await {
			let result = if let Some(sandbox_process) = &sandbox_process {
				Self::handle_process_control_signal_request(&sandbox, sandbox_process, request)
					.await
			} else {
				Err(tg::error!("the process was not spawned"))
			};
			let response = result.map(|()| {
				tg::process::control::ClientResponseOutput::Signal(
					tg::process::control::SignalClientResponseOutput {},
				)
			});
			let response = Self::process_control_response(id.clone(), response);
			sender.send(response).await?;
		}

		Ok(())
	}

	async fn handle_process_control_signal_request(
		sandbox: &tangram_sandbox::Sandbox,
		sandbox_process: &tangram_sandbox::Process,
		signal: tg::process::control::SignalServerRequestArg,
	) -> tg::Result<()> {
		sandbox
			.kill_process(sandbox_process, signal.signal)
			.await
			.map_err(|error| tg::error!(!error, "failed to signal the process"))?;
		Ok(())
	}
}
