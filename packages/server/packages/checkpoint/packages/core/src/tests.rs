use {super::State, std::sync::Arc, tangram_client::prelude::*};

fn params(value: &str) -> tg::checkpoint::Params {
	[("key".to_owned(), value.into())].into()
}

fn watch(state: &State, mode: tg::checkpoint::watch::Mode, params: tg::checkpoint::Params) -> u64 {
	let arg = tg::checkpoint::watch::Arg { mode, params };
	state.watch("checkpoint", arg)
}

async fn wait_count(state: &State, watch: u64, count: Option<u64>) -> tg::Result<u64> {
	let arg = tg::checkpoint::wait::Arg { after: None, count };
	let output = state.wait("checkpoint", watch, arg).await?.unwrap();
	let tg::checkpoint::wait::Output::Count(output) = output else {
		return Err(tg::error!("expected a count"));
	};
	Ok(output.count)
}

#[tokio::test]
async fn count_counts_matching_hits_without_pausing_them() {
	let state = State::new();
	let watch = watch(&state, tg::checkpoint::watch::Mode::Count, params("a"));

	// Each hit returns at once, and only the matching hits are counted.
	state.hit("checkpoint", params("a")).await;
	state.hit("checkpoint", params("b")).await;
	state.hit("checkpoint", params("a")).await;
	state.hit("other", params("a")).await;
	assert_eq!(state.count("checkpoint", watch), Some(2));
}

#[tokio::test]
async fn count_of_an_unknown_watch_is_none() {
	let state = State::new();
	assert_eq!(state.count("checkpoint", 0), None);
	let watch = watch(&state, tg::checkpoint::watch::Mode::Count, params("a"));
	assert_eq!(state.count("checkpoint", watch + 1), None);
	assert!(state.unwatch("checkpoint", watch));
	assert_eq!(state.count("checkpoint", watch), None);
}

#[tokio::test]
async fn count_includes_the_paused_hits_of_a_pausing_watch() {
	let state = Arc::new(State::new());
	let watch = watch(
		&state,
		tg::checkpoint::watch::Mode::Pause,
		tg::checkpoint::Params::new(),
	);
	assert_eq!(state.count("checkpoint", watch), Some(0));

	// Hit the checkpoint, which pauses until the hit is continued.
	let task = tokio::spawn({
		let state = state.clone();
		async move { state.hit("checkpoint", params("a")).await }
	});
	let arg = tg::checkpoint::wait::Arg::default();
	let output = state.wait("checkpoint", watch, arg).await.unwrap().unwrap();
	let tg::checkpoint::wait::Output::Hit(output) = output else {
		panic!("expected a hit");
	};
	assert_eq!(output.hit, 0);
	assert_eq!(state.count("checkpoint", watch), Some(1));
	assert!(!task.is_finished());

	// Continue the hit.
	assert!(state.continue_hit("checkpoint", watch, output.hit));
	task.await.unwrap();
	assert_eq!(state.count("checkpoint", watch), Some(1));
}

#[tokio::test]
async fn count_includes_the_hits_of_a_panicking_watch() {
	let state = Arc::new(State::new());
	let watch = watch(&state, tg::checkpoint::watch::Mode::Panic, params("a"));
	let task = tokio::spawn({
		let state = state.clone();
		async move { state.hit("checkpoint", params("a")).await }
	});
	assert!(task.await.unwrap_err().is_panic());
	assert_eq!(state.count("checkpoint", watch), Some(1));
}

#[tokio::test]
async fn wait_returns_once_the_count_is_reached() {
	let state = Arc::new(State::new());
	let watch = watch(
		&state,
		tg::checkpoint::watch::Mode::Count,
		tg::checkpoint::Params::new(),
	);

	// Wait for three hits while the checkpoint is hit.
	let task = tokio::spawn({
		let state = state.clone();
		async move { wait_count(&state, watch, Some(3)).await }
	});
	state.hit("checkpoint", params("a")).await;
	state.hit("checkpoint", params("a")).await;
	tokio::task::yield_now().await;
	assert!(!task.is_finished());
	state.hit("checkpoint", params("a")).await;
	assert_eq!(task.await.unwrap().unwrap(), 3);

	// A count that was already reached returns at once with the current count.
	assert_eq!(wait_count(&state, watch, Some(2)).await.unwrap(), 3);
}

#[tokio::test]
async fn wait_for_a_count_defaults_to_one() {
	let state = Arc::new(State::new());
	let watch = watch(
		&state,
		tg::checkpoint::watch::Mode::Count,
		tg::checkpoint::Params::new(),
	);
	let task = tokio::spawn({
		let state = state.clone();
		async move { wait_count(&state, watch, None).await }
	});
	tokio::task::yield_now().await;
	assert!(!task.is_finished());
	state.hit("checkpoint", params("a")).await;
	assert_eq!(task.await.unwrap().unwrap(), 1);
}

#[tokio::test]
async fn wait_rejects_an_arg_that_does_not_fit_the_mode() {
	let state = State::new();
	let count = watch(
		&state,
		tg::checkpoint::watch::Mode::Count,
		tg::checkpoint::Params::new(),
	);
	let pause = watch(
		&state,
		tg::checkpoint::watch::Mode::Pause,
		tg::checkpoint::Params::new(),
	);
	let panic = watch(&state, tg::checkpoint::watch::Mode::Panic, params("a"));
	let arg = tg::checkpoint::wait::Arg {
		after: Some(0),
		count: None,
	};
	assert!(state.wait("checkpoint", count, arg).await.is_err());
	let arg = tg::checkpoint::wait::Arg {
		after: None,
		count: Some(1),
	};
	assert!(state.wait("checkpoint", pause, arg).await.is_err());
	let arg = tg::checkpoint::wait::Arg::default();
	assert!(state.wait("checkpoint", panic, arg).await.is_err());
}

#[tokio::test]
async fn continue_on_a_counting_watch_is_a_no_op_for_a_seen_hit() {
	let state = State::new();
	let watch = watch(
		&state,
		tg::checkpoint::watch::Mode::Count,
		tg::checkpoint::Params::new(),
	);
	assert!(!state.continue_hit("checkpoint", watch, 0));
	state.hit("checkpoint", params("a")).await;
	assert!(state.continue_hit("checkpoint", watch, 0));
	assert!(!state.continue_hit("checkpoint", watch, 1));
}
