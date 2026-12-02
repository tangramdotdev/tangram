use crate::prelude::*;

impl tg::instance::Checkpoint for tg::Session {
	fn try_enable_checkpoint(
		&self,
		checkpoint: &str,
		arg: tg::checkpoint::enable::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::checkpoint::enable::Output>>> {
		self.try_enable_checkpoint(checkpoint, arg)
	}

	fn try_wait_checkpoint_hit(
		&self,
		checkpoint: &str,
		watch: u64,
		after: Option<u64>,
	) -> impl Future<Output = tg::Result<Option<tg::checkpoint::wait::Output>>> {
		self.try_wait_checkpoint_hit(checkpoint, watch, after)
	}

	fn try_continue_checkpoint_hit(
		&self,
		checkpoint: &str,
		watch: u64,
		hit: u64,
	) -> impl Future<Output = tg::Result<Option<()>>> {
		self.try_continue_checkpoint_hit(checkpoint, watch, hit)
	}

	fn try_disable_checkpoint(
		&self,
		checkpoint: &str,
		watch: u64,
	) -> impl Future<Output = tg::Result<Option<()>>> {
		self.try_disable_checkpoint(checkpoint, watch)
	}

	fn try_abort_checkpoint(
		&self,
		checkpoint: &str,
		arg: tg::checkpoint::abort::Arg,
	) -> impl Future<Output = tg::Result<Option<()>>> {
		self.try_abort_checkpoint(checkpoint, arg)
	}
}
