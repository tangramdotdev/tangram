use {crate::Session, tangram_client::prelude::*};

impl tg::instance::Checkpoint for Session {
	async fn try_enable_checkpoint(
		&self,
		checkpoint: &str,
		arg: tg::checkpoint::enable::Arg,
	) -> tg::Result<Option<tg::checkpoint::enable::Output>> {
		self.server
			.components
			.checkpoint
			.try_enable_checkpoint(self, checkpoint, arg)
			.await
	}

	async fn try_wait_checkpoint_hit(
		&self,
		checkpoint: &str,
		watch: u64,
		after: Option<u64>,
	) -> tg::Result<Option<tg::checkpoint::wait::Output>> {
		self.server
			.components
			.checkpoint
			.try_wait_checkpoint_hit(self, checkpoint, watch, after)
			.await
	}

	async fn try_continue_checkpoint_hit(
		&self,
		checkpoint: &str,
		watch: u64,
		hit: u64,
	) -> tg::Result<Option<()>> {
		self.server
			.components
			.checkpoint
			.try_continue_checkpoint_hit(self, checkpoint, watch, hit)
			.await
	}

	async fn try_disable_checkpoint(&self, checkpoint: &str, watch: u64) -> tg::Result<Option<()>> {
		self.server
			.components
			.checkpoint
			.try_disable_checkpoint(self, checkpoint, watch)
			.await
	}

	async fn try_abort_checkpoint(
		&self,
		checkpoint: &str,
		arg: tg::checkpoint::abort::Arg,
	) -> tg::Result<Option<()>> {
		self.server
			.components
			.checkpoint
			.try_abort_checkpoint(self, checkpoint, arg)
			.await
	}
}
