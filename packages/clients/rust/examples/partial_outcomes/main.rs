//! A single-process model of publishing a file before the final outcome.
//! The two handles below stand in for the producing and waiting sessions.

use {std::collections::BTreeMap, tangram_client::prelude::*, tokio::sync::watch};

#[cfg(test)]
mod tests;

struct Producer(watch::Sender<State>);

struct Process(watch::Receiver<State>);

#[derive(Default)]
struct State {
	outcome: Option<tg::process::Outcome>,
	partials: BTreeMap<String, tg::Artifact>,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> tg::Result<()> {
	let (mut compiler, process) = start();
	let (started, dependent) = tokio::sync::oneshot::channel();

	// Hold the compiler open until the dependent starts.
	let compile = async {
		let metadata = tg::File::from("crate metadata");
		compiler.publish("metadata", metadata.clone().into())?;
		dependent.await.unwrap();
		let library = tg::File::from("compiled library");
		let output = tg::Value::Map(BTreeMap::from([
			("library".to_owned(), library.into()),
			("metadata".to_owned(), metadata.into()),
		]));
		let outcome = tg::process::Outcome {
			checksum: None,
			error: None,
			exit: 0,
			output: Some(output),
		};
		compiler.finish(outcome);

		Ok(())
	};

	// Give the dependent the file and still check the final outcome.
	let consume = async {
		let metadata = process
			.wait_for_output("metadata")
			.await?
			.unwrap()
			.unwrap_file();
		println!("The dependent can start with the metadata.");
		started.send(()).unwrap();

		// Check that the final output still contains the published file.
		let output = process.wait().await?.into_output()?.unwrap_map();
		let Some(tg::Value::Object(tg::Object::File(file))) = output.get("metadata") else {
			return Err(tg::error!("the compiler omitted the published metadata"));
		};
		if file.id() != metadata.id() {
			return Err(tg::error!("the compiler replaced the published metadata"));
		}
		println!("The compiler succeeded.");

		Ok(())
	};

	tokio::try_join!(compile, consume)?;

	Ok(())
}

fn start() -> (Producer, Process) {
	let (sender, receiver) = watch::channel(State::default());

	(Producer(sender), Process(receiver))
}

impl Producer {
	fn publish(&mut self, name: &str, artifact: tg::Artifact) -> tg::Result<()> {
		// Allow a retry to repeat the same publication.
		if let Some(previous) = self.0.borrow().partials.get(name) {
			if previous.id() != artifact.id() {
				return Err(tg::error!(%name, "the output was already published"));
			}

			return Ok(());
		}

		// Keep the artifact handle for observers that subscribe later.
		self.0.send_modify(|state| {
			state.partials.insert(name.to_owned(), artifact);
		});

		Ok(())
	}

	fn finish(self, outcome: tg::process::Outcome) {
		self.0.send_modify(|state| state.outcome = Some(outcome));
	}
}

impl Process {
	async fn wait_for_output(&self, name: &str) -> tg::Result<Option<tg::Artifact>> {
		let mut receiver = self.0.clone();
		let state = receiver
			.wait_for(|state| state.partials.contains_key(name) || state.outcome.is_some())
			.await
			.map_err(|error| tg::error!(!error, "the producer disconnected"))?;

		Ok(state.partials.get(name).cloned())
	}

	async fn wait(&self) -> tg::Result<tg::process::Outcome> {
		let mut receiver = self.0.clone();
		let state = receiver
			.wait_for(|state| state.outcome.is_some())
			.await
			.map_err(|error| tg::error!(!error, "the producer disconnected"))?;

		Ok(state.outcome.clone().unwrap())
	}
}
