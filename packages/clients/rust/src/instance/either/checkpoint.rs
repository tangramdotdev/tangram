use {crate::prelude::*, futures::FutureExt as _};

impl<L, R> tg::instance::Checkpoint for tg::Either<L, R>
where
	L: tg::instance::Checkpoint,
	R: tg::instance::Checkpoint,
{
	fn try_enable_checkpoint(
		&self,
		checkpoint: &str,
		arg: tg::checkpoint::enable::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::checkpoint::enable::Output>>> {
		match self {
			tg::Either::Left(instance) => instance
				.try_enable_checkpoint(checkpoint, arg)
				.left_future(),
			tg::Either::Right(instance) => instance
				.try_enable_checkpoint(checkpoint, arg)
				.right_future(),
		}
	}

	fn try_wait_checkpoint_hit(
		&self,
		checkpoint: &str,
		watch: u64,
		after: Option<u64>,
	) -> impl Future<Output = tg::Result<Option<tg::checkpoint::wait::Output>>> {
		match self {
			tg::Either::Left(instance) => instance
				.try_wait_checkpoint_hit(checkpoint, watch, after)
				.left_future(),
			tg::Either::Right(instance) => instance
				.try_wait_checkpoint_hit(checkpoint, watch, after)
				.right_future(),
		}
	}

	fn try_continue_checkpoint_hit(
		&self,
		checkpoint: &str,
		watch: u64,
		hit: u64,
	) -> impl Future<Output = tg::Result<Option<()>>> {
		match self {
			tg::Either::Left(instance) => instance
				.try_continue_checkpoint_hit(checkpoint, watch, hit)
				.left_future(),
			tg::Either::Right(instance) => instance
				.try_continue_checkpoint_hit(checkpoint, watch, hit)
				.right_future(),
		}
	}

	fn try_disable_checkpoint(
		&self,
		checkpoint: &str,
		watch: u64,
	) -> impl Future<Output = tg::Result<Option<()>>> {
		match self {
			tg::Either::Left(instance) => instance
				.try_disable_checkpoint(checkpoint, watch)
				.left_future(),
			tg::Either::Right(instance) => instance
				.try_disable_checkpoint(checkpoint, watch)
				.right_future(),
		}
	}

	fn try_abort_checkpoint(
		&self,
		checkpoint: &str,
		arg: tg::checkpoint::abort::Arg,
	) -> impl Future<Output = tg::Result<Option<()>>> {
		match self {
			tg::Either::Left(instance) => {
				instance.try_abort_checkpoint(checkpoint, arg).left_future()
			},
			tg::Either::Right(instance) => instance
				.try_abort_checkpoint(checkpoint, arg)
				.right_future(),
		}
	}
}
