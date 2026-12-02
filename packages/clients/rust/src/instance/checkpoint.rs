use crate::prelude::*;

pub trait Checkpoint: Clone + Unpin + Send + Sync + 'static {
	fn enable_checkpoint(
		&self,
		checkpoint: &str,
		arg: tg::checkpoint::enable::Arg,
	) -> impl Future<Output = tg::Result<tg::checkpoint::enable::Output>> + Send {
		async move {
			self.try_enable_checkpoint(checkpoint, arg)
				.await?
				.ok_or_else(|| tg::error!("checkpoints are not enabled"))
		}
	}

	fn try_enable_checkpoint(
		&self,
		checkpoint: &str,
		arg: tg::checkpoint::enable::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::checkpoint::enable::Output>>> + Send;

	fn wait_checkpoint_hit(
		&self,
		checkpoint: &str,
		watch: u64,
	) -> impl Future<Output = tg::Result<tg::checkpoint::wait::Output>> + Send {
		async move {
			self.try_wait_checkpoint_hit(checkpoint, watch, None)
				.await?
				.ok_or_else(|| tg::error!("failed to find the checkpoint watch"))
		}
	}

	fn try_wait_checkpoint_hit(
		&self,
		checkpoint: &str,
		watch: u64,
		after: Option<u64>,
	) -> impl Future<Output = tg::Result<Option<tg::checkpoint::wait::Output>>> + Send;

	fn continue_checkpoint_hit(
		&self,
		checkpoint: &str,
		watch: u64,
		hit: u64,
	) -> impl Future<Output = tg::Result<()>> + Send {
		async move {
			self.try_continue_checkpoint_hit(checkpoint, watch, hit)
				.await?
				.ok_or_else(|| tg::error!("failed to find the checkpoint hit"))
		}
	}

	fn try_continue_checkpoint_hit(
		&self,
		checkpoint: &str,
		watch: u64,
		hit: u64,
	) -> impl Future<Output = tg::Result<Option<()>>> + Send;

	fn disable_checkpoint(
		&self,
		checkpoint: &str,
		watch: u64,
	) -> impl Future<Output = tg::Result<()>> + Send {
		async move {
			self.try_disable_checkpoint(checkpoint, watch)
				.await?
				.ok_or_else(|| tg::error!("failed to find the checkpoint watch"))
		}
	}

	fn try_disable_checkpoint(
		&self,
		checkpoint: &str,
		watch: u64,
	) -> impl Future<Output = tg::Result<Option<()>>> + Send;

	fn abort_checkpoint(
		&self,
		checkpoint: &str,
		arg: tg::checkpoint::abort::Arg,
	) -> impl Future<Output = tg::Result<()>> + Send {
		async move {
			self.try_abort_checkpoint(checkpoint, arg)
				.await?
				.ok_or_else(|| tg::error!("checkpoints are not enabled"))
		}
	}

	fn try_abort_checkpoint(
		&self,
		checkpoint: &str,
		arg: tg::checkpoint::abort::Arg,
	) -> impl Future<Output = tg::Result<Option<()>>> + Send;
}

impl tg::instance::Checkpoint for tg::Client {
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
