use {crate::Server, tangram_client::prelude::*};

impl tg::instance::Checkpoint for Server {
	async fn try_enable_checkpoint(
		&self,
		checkpoint: &str,
		arg: tg::checkpoint::enable::Arg,
	) -> tg::Result<Option<tg::checkpoint::enable::Output>> {
		self.session(&self.context)
			.try_enable_checkpoint(checkpoint, arg)
			.await
	}

	async fn try_wait_checkpoint_hit(
		&self,
		checkpoint: &str,
		watch: u64,
		after: Option<u64>,
	) -> tg::Result<Option<tg::checkpoint::wait::Output>> {
		self.session(&self.context)
			.try_wait_checkpoint_hit(checkpoint, watch, after)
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

	async fn try_disable_checkpoint(&self, checkpoint: &str, watch: u64) -> tg::Result<Option<()>> {
		self.session(&self.context)
			.try_disable_checkpoint(checkpoint, watch)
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
}
