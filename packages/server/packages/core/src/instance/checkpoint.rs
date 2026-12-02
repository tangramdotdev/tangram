use {crate::Server, tangram_client::prelude::*};

impl tg::instance::Checkpoint for Server {
	async fn try_watch_checkpoint(
		&self,
		checkpoint: &str,
		arg: tg::checkpoint::watch::Arg,
	) -> tg::Result<Option<tg::checkpoint::watch::Output>> {
		self.session(&self.context)
			.try_watch_checkpoint(checkpoint, arg)
			.await
	}

	async fn try_wait_checkpoint_hit(
		&self,
		checkpoint: &str,
		watch: u64,
		hit: u64,
	) -> tg::Result<Option<tg::checkpoint::wait::Output>> {
		self.session(&self.context)
			.try_wait_checkpoint_hit(checkpoint, watch, hit)
			.await
	}

	async fn try_continue_checkpoint_hit(
		&self,
		checkpoint: &str,
		watch: u64,
		hit: u64,
	) -> tg::Result<Option<()>> {
		self.session(&self.context)
			.try_continue_checkpoint_hit(checkpoint, watch, hit)
			.await
	}

	async fn try_unwatch_checkpoint(&self, checkpoint: &str, watch: u64) -> tg::Result<Option<()>> {
		self.session(&self.context)
			.try_unwatch_checkpoint(checkpoint, watch)
			.await
	}

	async fn try_abort_checkpoint(
		&self,
		checkpoint: &str,
		arg: tg::checkpoint::abort::Arg,
	) -> tg::Result<Option<()>> {
		self.session(&self.context)
			.try_abort_checkpoint(checkpoint, arg)
			.await
	}

	async fn try_panic_checkpoint(
		&self,
		checkpoint: &str,
		arg: tg::checkpoint::panic::Arg,
	) -> tg::Result<Option<()>> {
		self.session(&self.context)
			.try_panic_checkpoint(checkpoint, arg)
			.await
	}

	async fn try_unpanic_checkpoint(&self, checkpoint: &str) -> tg::Result<Option<()>> {
		self.session(&self.context)
			.try_unpanic_checkpoint(checkpoint)
			.await
	}
}
