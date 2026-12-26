use {
	crate::prelude::*,
	futures::{Stream, StreamExt as _, future, stream},
	indexmap::IndexMap,
	std::{
		sync::{Arc, Mutex, RwLock, atomic::AtomicU64},
		time::Duration,
	},
	tangram_futures::stream::Ext as _,
	tokio::sync::watch,
	tokio_stream::wrappers::IntervalStream,
};

#[cfg(test)]
mod tests;

/// The events that every stream receives in order, which are all of the events except the indicators.
type Events<T> = Vec<tg::Result<tg::progress::Event<T>>>;

#[derive(Clone, Debug)]
pub struct Handle<T> {
	events: watch::Sender<Events<T>>,
	indicators: Arc<RwLock<IndexMap<String, Indicator>>>,
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
struct Indicator {
	current: Option<AtomicU64>,
	format: tg::progress::IndicatorFormat,
	name: String,
	title: Mutex<String>,
	total: Option<AtomicU64>,
}

impl<T> Handle<T>
where
	T: Clone + Send + Sync,
{
	#[must_use]
	pub fn new() -> Self {
		let events = watch::Sender::new(Vec::new());
		let indicators = Arc::new(RwLock::new(IndexMap::new()));
		Self { events, indicators }
	}

	pub fn diagnostic(&self, diagnostic: tg::diagnostic::Data) {
		self.send(Ok(tg::progress::Event::Diagnostic(diagnostic)));
	}

	pub fn spinner(&self, name: &str, title: &str) {
		self.start(
			name.to_owned(),
			title.to_owned(),
			tg::progress::IndicatorFormat::Normal,
			None,
			None,
		);
	}

	pub fn start(
		&self,
		name: String,
		title: String,
		format: tg::progress::IndicatorFormat,
		current: Option<u64>,
		total: Option<u64>,
	) {
		let indicator = Indicator {
			current: current.map(AtomicU64::new),
			format,
			name: name.clone(),
			title: Mutex::new(title),
			total: total.map(AtomicU64::new),
		};
		self.indicators.write().unwrap().insert(name, indicator);
	}

	pub fn increment(&self, name: &str, amount: u64) {
		if let Some(indicator) = self.indicators.read().unwrap().get(name) {
			indicator
				.current
				.as_ref()
				.unwrap()
				.fetch_add(amount, std::sync::atomic::Ordering::Relaxed);
		}
	}

	pub fn set(&self, name: &str, value: u64) {
		if let Some(indicator) = self.indicators.read().unwrap().get(name) {
			indicator
				.current
				.as_ref()
				.unwrap()
				.store(value, std::sync::atomic::Ordering::Relaxed);
		}
	}

	pub fn set_total(&self, name: &str, total: impl Into<Option<u64>>) {
		if let Some(indicator) = self.indicators.write().unwrap().get_mut(name) {
			indicator.total = total.into().map(Into::into);
		}
	}

	pub fn finish(&self, name: &str) {
		self.indicators.write().unwrap().shift_remove(name);
	}

	pub fn finish_all(&self) {
		self.indicators.write().unwrap().clear();
	}

	pub fn log(&self, level: Option<tg::progress::Level>, message: String) {
		let log = tg::progress::Log { level, message };
		self.send(Ok(tg::progress::Event::Log(log)));
	}

	pub fn output(&self, output: T) {
		self.send(Ok(tg::progress::Event::Output(output)));
	}

	pub fn error(&self, error: tg::Error) {
		self.send(Err(error));
	}

	pub fn forward<U>(&self, event: tg::Result<tg::progress::Event<U>>) -> Option<U> {
		let event = match event {
			Ok(event) => event,
			Err(error) => {
				self.error(error);
				return None;
			},
		};
		match event {
			tg::progress::Event::Diagnostic(event) => {
				self.diagnostic(event);
			},
			tg::progress::Event::Indicators(indicators) => {
				*self.indicators.write().unwrap() = indicators
					.into_iter()
					.map(|indicator| {
						let name = indicator.name.clone();
						let indicator = Indicator {
							current: indicator.current.map(AtomicU64::new),
							format: indicator.format,
							name: indicator.name,
							title: Mutex::new(indicator.title),
							total: indicator.total.map(AtomicU64::new),
						};
						(name, indicator)
					})
					.collect();
			},
			tg::progress::Event::Resolved(edge) => {
				self.send(Ok(tg::progress::Event::Resolved(edge)));
			},
			tg::progress::Event::Log(event) => {
				self.log(event.level, event.message);
			},
			tg::progress::Event::Output(output) => {
				self.indicators.write().unwrap().clear();
				return Some(output);
			},
		}
		None
	}

	/// Create a stream of every event from the first one through the output or error, with the current indicators at each interval.
	pub fn stream(
		&self,
		interval: Duration,
	) -> impl Stream<Item = tg::Result<tg::progress::Event<T>>> + Send + use<T> {
		// Read the events from the start, and then wait for more.
		let state = (self.events.subscribe(), 0);
		let events = stream::unfold(state, |(mut receiver, index)| async move {
			let event = receiver
				.wait_for(|events| events.len() > index)
				.await
				.ok()?[index]
				.clone();
			Some((event, (receiver, index + 1)))
		});

		// Sample the indicators.
		let indicators = self.indicators.clone();
		let interval = tokio::time::interval(interval);
		let updates = IntervalStream::new(interval)
			.skip(1)
			.map(move |_| Ok(Self::get_indicators_event(&indicators)));

		// Merge the events and the changed indicators, and end after the output or error.
		let previous_indicators = Arc::new(RwLock::new(None));
		stream::select(events, updates)
			.filter(move |result| {
				future::ready(match result {
					Ok(tg::progress::Event::Indicators(current_indicators)) => {
						let mut previous_indicators = previous_indicators.write().unwrap();
						if previous_indicators
							.as_ref()
							.is_some_and(|indicators| indicators == current_indicators)
						{
							false
						} else {
							previous_indicators.replace(current_indicators.clone());
							!current_indicators.is_empty()
						}
					},
					_ => true,
				})
			})
			.take_while_inclusive(|event| future::ready(!Self::is_terminal(event)))
	}

	fn send(&self, event: tg::Result<tg::progress::Event<T>>) {
		// Append the event unless the output or error was already sent.
		self.events.send_if_modified(|events| {
			if events.last().is_some_and(Self::is_terminal) {
				return false;
			}
			events.push(event);

			true
		});
	}

	fn is_terminal(event: &tg::Result<tg::progress::Event<T>>) -> bool {
		matches!(event, Ok(tg::progress::Event::Output(_)) | Err(_))
	}

	fn get_indicators_event(
		indicators: &RwLock<IndexMap<String, Indicator>>,
	) -> tg::progress::Event<T> {
		let indicators = indicators
			.read()
			.unwrap()
			.values()
			.map(|indicator| {
				let current = indicator
					.current
					.as_ref()
					.map(|value| value.load(std::sync::atomic::Ordering::Relaxed));
				let format = indicator.format.clone();
				let name = indicator.name.clone();
				let title = indicator.title.lock().unwrap().clone();
				let total = indicator
					.total
					.as_ref()
					.map(|value| value.load(std::sync::atomic::Ordering::Relaxed));
				tg::progress::Indicator {
					current,
					format,
					name,
					title,
					total,
				}
			})
			.collect();
		tg::progress::Event::Indicators(indicators)
	}
}

impl<T> Default for Handle<T>
where
	T: Clone + Send + Sync,
{
	fn default() -> Self {
		Self::new()
	}
}
