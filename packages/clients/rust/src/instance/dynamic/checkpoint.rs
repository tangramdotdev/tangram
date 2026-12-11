use {super::Instance, crate::prelude::*, futures::future::BoxFuture};

impl tg::instance::Checkpoint for Instance {
	fn try_watch_checkpoint(
		&self,
		checkpoint: &str,
		arg: tg::checkpoint::watch::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::checkpoint::watch::Output>>> {
		// SAFETY: The erased future borrows the instance and checkpoint for the returned future's lifetime.
		unsafe {
			std::mem::transmute::<_, BoxFuture<'_, _>>(self.0.try_watch_checkpoint(checkpoint, arg))
		}
	}

	fn try_wait_checkpoint_hit(
		&self,
		checkpoint: &str,
		watch: u64,
		arg: tg::checkpoint::wait::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::checkpoint::wait::Output>>> {
		// SAFETY: The erased future borrows the instance and checkpoint for the returned future's lifetime.
		unsafe {
			std::mem::transmute::<_, BoxFuture<'_, _>>(
				self.0.try_wait_checkpoint_hit(checkpoint, watch, arg),
			)
		}
	}

	fn try_count_checkpoint_hits(
		&self,
		checkpoint: &str,
		watch: u64,
	) -> impl Future<Output = tg::Result<Option<tg::checkpoint::count::Output>>> {
		// SAFETY: The erased future borrows the instance and checkpoint for the returned future's lifetime.
		unsafe {
			std::mem::transmute::<_, BoxFuture<'_, _>>(
				self.0.try_count_checkpoint_hits(checkpoint, watch),
			)
		}
	}

	fn try_continue_checkpoint_hit(
		&self,
		checkpoint: &str,
		watch: u64,
		hit: u64,
	) -> impl Future<Output = tg::Result<Option<()>>> {
		// SAFETY: The erased future borrows the instance and checkpoint for the returned future's lifetime.
		unsafe {
			std::mem::transmute::<_, BoxFuture<'_, _>>(
				self.0.try_continue_checkpoint_hit(checkpoint, watch, hit),
			)
		}
	}

	fn try_unwatch_checkpoint(
		&self,
		checkpoint: &str,
		watch: u64,
	) -> impl Future<Output = tg::Result<Option<()>>> {
		// SAFETY: The erased future borrows the instance and checkpoint for the returned future's lifetime.
		unsafe {
			std::mem::transmute::<_, BoxFuture<'_, _>>(
				self.0.try_unwatch_checkpoint(checkpoint, watch),
			)
		}
	}

	fn try_abort_checkpoint(
		&self,
		checkpoint: &str,
		arg: tg::checkpoint::abort::Arg,
	) -> impl Future<Output = tg::Result<Option<()>>> {
		// SAFETY: The erased future borrows the instance and checkpoint for the returned future's lifetime.
		unsafe {
			std::mem::transmute::<_, BoxFuture<'_, _>>(self.0.try_abort_checkpoint(checkpoint, arg))
		}
	}
}
