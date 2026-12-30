use {
	crate::{Server, Session, config},
	futures::{
		StreamExt as _, TryFutureExt as _,
		future::{self, Either},
		stream::FuturesOrdered,
	},
	std::{ops::ControlFlow, pin::pin},
	tangram_client::prelude::*,
};

#[cfg(test)]
mod tests;

pub struct Candidates {
	current: tg::Location,
	error: Option<tg::Error>,
	remaining: Option<std::vec::IntoIter<tg::Location>>,
	walk: bool,
}

pub struct Output {
	pub local: Option<Local>,
	pub remotes: Vec<Remote>,
}

pub struct Local {
	pub current: bool,
	pub regions: Vec<String>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct Remote {
	pub name: String,
	pub regions: Option<Vec<String>>,
}

/// Try the local future alongside the regions and then the remotes, and return the first result found, or else the first error in the order of the futures.
pub async fn await_first_found_of_local_regions_remotes_futures<T>(
	local_future: impl Future<Output = tg::Result<Option<T>>>,
	regions_future: impl Future<Output = tg::Result<Option<T>>>,
	remotes_future: impl Future<Output = tg::Result<Option<T>>>,
) -> tg::Result<Option<T>> {
	let output = await_first_found_of_local_regions_remotes_attempts(
		local_future.map_ok(ControlFlow::Break),
		regions_future.map_ok(ControlFlow::Break),
		remotes_future.map_ok(ControlFlow::Break),
	)
	.await?;
	match output {
		ControlFlow::Break(output) => Ok(output),
		ControlFlow::Continue(error) => Err(error),
	}
}

/// Try the local attempt alongside the regions and then the remotes, and return the first result found, or else the first error in the order of the attempts, or else the first error that the caller may retry.
pub async fn await_first_found_of_local_regions_remotes_attempts<T>(
	local_attempt: impl Future<Output = tg::Result<ControlFlow<Option<T>, tg::Error>>>,
	regions_attempt: impl Future<Output = tg::Result<ControlFlow<Option<T>, tg::Error>>>,
	remotes_attempt: impl Future<Output = tg::Result<ControlFlow<Option<T>, tg::Error>>>,
) -> tg::Result<ControlFlow<Option<T>, tg::Error>> {
	let local_attempt = pin!(local_attempt);
	let regions_and_remotes_attempt = pin!(async {
		let regions = regions_attempt.await;
		if matches!(regions, Ok(ControlFlow::Break(Some(_)))) {
			return regions;
		}
		let remotes = remotes_attempt.await;
		combine_attempts(regions, remotes)
	});
	match future::select(local_attempt, regions_and_remotes_attempt).await {
		Either::Left((local, regions_and_remotes_attempt)) => {
			if matches!(local, Ok(ControlFlow::Break(Some(_)))) {
				return local;
			}
			let regions_and_remotes = regions_and_remotes_attempt.await;
			combine_attempts(local, regions_and_remotes)
		},
		Either::Right((regions_and_remotes, local_attempt)) => {
			if matches!(regions_and_remotes, Ok(ControlFlow::Break(Some(_)))) {
				return regions_and_remotes;
			}
			let local = local_attempt.await;
			combine_attempts(local, regions_and_remotes)
		},
	}
}

/// Try the regions and then the remotes, and return the first result found, or else the first error in the order of the futures.
pub async fn await_regions_future_then_remotes_future<T>(
	regions_future: impl Future<Output = tg::Result<Option<T>>>,
	remotes_future: impl Future<Output = tg::Result<Option<T>>>,
) -> tg::Result<Option<T>> {
	let regions = regions_future.await;
	if matches!(regions, Ok(Some(_))) {
		return regions;
	}
	let remotes = remotes_future.await;
	combine_results(regions, remotes)
}

/// Try the futures at once, and return the result of the first future, in order, that finds the item or fails, as soon as every future before it has not found the item.
pub async fn await_first_found_or_failed_in_order<T>(
	futures: impl IntoIterator<Item = impl Future<Output = tg::Result<Option<T>>>>,
) -> tg::Result<Option<T>> {
	let mut futures = futures.into_iter().collect::<FuturesOrdered<_>>();
	while let Some(result) = futures.next().await {
		if !matches!(result, Ok(None)) {
			return result;
		}
	}

	Ok(None)
}

/// Combine the results of two locations, in order: a result that was found, or else an error, or else none.
pub fn combine_results<T>(
	first: tg::Result<Option<T>>,
	second: tg::Result<Option<T>>,
) -> tg::Result<Option<T>> {
	match (first, second) {
		(Ok(Some(output)), _) | (_, Ok(Some(output))) => Ok(Some(output)),
		(Err(error), _) | (_, Err(error)) => Err(error),
		(Ok(None), Ok(None)) => Ok(None),
	}
}

/// Combine the attempts of two locations, in order: a result that was found, or else an error, or else an error that the caller may retry, or else none.
pub fn combine_attempts<T>(
	first: tg::Result<ControlFlow<Option<T>, tg::Error>>,
	second: tg::Result<ControlFlow<Option<T>, tg::Error>>,
) -> tg::Result<ControlFlow<Option<T>, tg::Error>> {
	match (first, second) {
		(Ok(ControlFlow::Break(Some(output))), _) | (_, Ok(ControlFlow::Break(Some(output)))) => {
			Ok(ControlFlow::Break(Some(output)))
		},
		(Err(error), _) | (_, Err(error)) => Err(error),
		(Ok(ControlFlow::Continue(error)), _) | (_, Ok(ControlFlow::Continue(error))) => {
			Ok(ControlFlow::Continue(error))
		},
		(Ok(ControlFlow::Break(None)), Ok(ControlFlow::Break(None))) => {
			Ok(ControlFlow::Break(None))
		},
	}
}

impl Remote {
	/// Forward the selected regions as local regions of the remote.
	#[must_use]
	pub fn local_arg(&self) -> tg::location::Arg {
		let local = tg::location::arg::LocalComponent {
			regions: self.regions.clone(),
		};
		tg::location::Arg(vec![tg::location::arg::Component::Local(local)])
	}

	/// Translate the responding region into the caller's remote location.
	#[must_use]
	pub fn location(&self, source: Option<&tg::Location>) -> tg::Location {
		let region = match source {
			Some(tg::Location::Local(local)) => local.region.clone(),
			Some(tg::Location::Remote(remote)) => remote.region.clone(),
			None => None,
		}
		.or_else(|| match self.regions.as_deref() {
			Some([region]) => Some(region.clone()),
			_ => None,
		});
		tg::Location::Remote(tg::location::Remote {
			name: self.name.clone(),
			region,
		})
	}
}

impl Candidates {
	#[must_use]
	pub fn new(current: tg::Location, walk: bool) -> Self {
		Self {
			current,
			error: None,
			remaining: None,
			walk,
		}
	}

	#[must_use]
	pub fn current(&self) -> &tg::Location {
		&self.current
	}

	/// Remember the first error from another region or remote while trying the remaining locations.
	pub async fn try_other<T>(
		&mut self,
		future: impl Future<Output = tg::Result<Option<T>>>,
	) -> tg::Result<Option<T>> {
		match future.await {
			Err(error) if self.walk => {
				tracing::warn!(error = %error.trace(), location = %self.current, "failed to schedule at the location");
				self.error.get_or_insert(error);
				Ok(None)
			},
			result => result,
		}
	}

	pub async fn advance(&mut self, session: &Session) -> tg::Result<bool> {
		if !self.walk {
			return Ok(false);
		}

		// Resolve the remaining locations only after the first attempt.
		if self.remaining.is_none() {
			let first = session.server.normalize_location(self.current.clone());
			let mut locations = session.candidate_locations().await?;
			locations.retain(|location| *location != first);
			self.remaining = Some(locations.into_iter());
		}
		if let Some(location) = self.remaining.as_mut().unwrap().next() {
			self.current = location;
			return Ok(true);
		}
		if let Some(error) = self.error.take() {
			return Err(error);
		}

		Ok(false)
	}
}

impl Server {
	/// Normalize a location in this server's region to the location of this server.
	#[must_use]
	pub fn normalize_location(&self, location: tg::Location) -> tg::Location {
		match location {
			tg::Location::Local(tg::location::Local {
				region: Some(region),
			}) if Some(region.as_str()) == self.config.region.as_deref() => {
				tg::Location::Local(tg::location::Local::default())
			},
			location => location,
		}
	}

	/// Resolve one location while preserving an explicit region, including the current region.
	pub(crate) fn location_with_default(
		&self,
		arg: Option<&tg::location::Arg>,
		default: tg::Location,
	) -> tg::Result<tg::Location> {
		let current_region = self.config.region.as_deref();
		let configured_regions = self.config.regions.entries.as_deref();
		validate_region_config(current_region, configured_regions)?;

		let Some(arg) = arg else {
			return Ok(default);
		};

		let location = arg
			.to_location()
			.ok_or_else(|| tg::error!("expected exactly one location"))?;

		let tg::Location::Local(local) = location else {
			return Ok(location);
		};

		let Some(region) = local.region else {
			return Ok(tg::Location::Local(local));
		};

		validate_regions(
			current_region,
			configured_regions,
			std::slice::from_ref(&region),
		)?;

		let location = tg::Location::Local(tg::location::Local {
			region: Some(region),
		});

		Ok(location)
	}
}

impl Session {
	/// Resolve one location from the arg, or else this server.
	pub fn local_location(&self, arg: Option<&tg::location::Arg>) -> tg::Result<tg::Location> {
		let default = tg::Location::Local(tg::location::Local::default());
		self.server.location_with_default(arg, default)
	}

	/// Resolve one location for managing named things from the arg, or else the default remote, which stands in for this server, or else this server.
	pub async fn default_location(
		&self,
		arg: Option<&tg::location::Arg>,
	) -> tg::Result<tg::Location> {
		let default = if arg.is_none() && self.try_get_default_remote().await?.is_some() {
			tg::Location::Remote(tg::location::Remote {
				name: "default".into(),
				region: None,
			})
		} else {
			tg::Location::Local(tg::location::Local::default())
		};
		self.server.location_with_default(arg, default)
	}

	/// Get the remote named default.
	pub async fn try_get_default_remote(&self) -> tg::Result<Option<tg::remote::get::Output>> {
		let remote = tg::remote::Selector::Name("default".to_owned());
		let arg = tg::remote::get::Arg::default();
		self.try_get_remote(&remote, arg).await
	}

	/// Get the locations that a create without an explicit location tries in order: this server, each other region, and each remote.
	async fn candidate_locations(&self) -> tg::Result<Vec<tg::Location>> {
		let locations = self
			.locations(None)
			.await
			.map_err(|error| tg::error!(!error, "failed to resolve the locations"))?;
		let mut candidates = vec![tg::Location::Local(tg::location::Local::default())];
		let regions = locations.local.map_or_else(Vec::new, |local| local.regions);
		candidates.extend(regions.into_iter().map(|region| {
			tg::Location::Local(tg::location::Local {
				region: Some(region),
			})
		}));
		candidates.extend(locations.remotes.into_iter().map(|remote| {
			tg::Location::Remote(tg::location::Remote {
				name: remote.name,
				region: None,
			})
		}));

		Ok(candidates)
	}

	pub async fn locations(&self, arg: Option<&tg::location::Arg>) -> tg::Result<Output> {
		let current_region = self.server.config.region.as_deref();
		let configured_regions = self.server.config.regions.entries.as_deref();
		validate_region_config(current_region, configured_regions)?;

		let regions = configured_regions.map_or_else(Vec::new, |regions| {
			regions
				.iter()
				.filter_map(|region| {
					if Some(region.name.as_str()) == current_region {
						None
					} else {
						Some(region.name.clone())
					}
				})
				.collect()
		});

		let Some(arg) = arg else {
			let arg = tg::remote::list::Arg::default();
			let output = self.list_all_remotes(arg).await?;
			let remotes = output
				.items
				.into_iter()
				.map(|data| Remote {
					name: data.name,
					regions: None,
				})
				.collect();
			let output = Output {
				local: Some(Local {
					current: true,
					regions,
				}),
				remotes,
			};
			return Ok(output);
		};

		let mut local = None;
		let mut remotes: Vec<Remote> = Vec::new();

		for component in &arg.0 {
			match component {
				tg::location::arg::Component::Local(component) => match &component.regions {
					None => {
						local = Some(Local {
							current: true,
							regions: regions.clone(),
						});
					},
					Some(regions) => {
						let regions = canonicalize_regions(regions.clone());
						validate_regions(current_region, configured_regions, &regions)?;
						let local_ = local.get_or_insert(Local {
							current: false,
							regions: Vec::new(),
						});
						for region in regions {
							if Some(region.as_str()) == current_region {
								local_.current = true;
							} else if !local_.regions.contains(&region) {
								local_.regions.push(region);
							}
						}
					},
				},
				tg::location::arg::Component::Remote(component) => {
					let regions = component.regions.clone().map(canonicalize_regions);
					if let Some(existing) = remotes
						.iter_mut()
						.find(|remote| remote.name == component.name)
					{
						match (&mut existing.regions, regions) {
							(_, None) => existing.regions = None,
							(None, Some(_)) => (),
							(Some(existing_regions), Some(regions)) => {
								for region in regions {
									if !existing_regions.contains(&region) {
										existing_regions.push(region);
									}
								}
							},
						}
					} else {
						remotes.push(Remote {
							name: component.name.clone(),
							regions,
						});
					}
				},
			}
		}

		let output = Output { local, remotes };

		Ok(output)
	}
}

fn validate_region_config(
	current_region: Option<&str>,
	configured_regions: Option<&[config::Region]>,
) -> tg::Result<()> {
	match (current_region, configured_regions) {
		(None, None) => Ok(()),
		(Some(current_region), Some(configured_regions))
			if configured_regions
				.iter()
				.any(|configured_region| configured_region.name == current_region) =>
		{
			Ok(())
		},
		(Some(_), Some(_)) => Err(tg::error!("expected regions to include the current region")),
		_ => Err(tg::error!(
			"expected region and regions to either both be set or both be unset"
		)),
	}
}

fn validate_regions(
	current_region: Option<&str>,
	configured_regions: Option<&[config::Region]>,
	regions: &[String],
) -> tg::Result<()> {
	if current_region.is_none() && !regions.is_empty() {
		return Err(tg::error!("regions are not configured"));
	}
	if let Some(configured_regions) = configured_regions {
		for region in regions {
			if !configured_regions
				.iter()
				.any(|configured_region| configured_region.name == *region)
			{
				return Err(tg::error!(%region, "invalid region"));
			}
		}
	}
	Ok(())
}

fn canonicalize_regions(regions: Vec<String>) -> Vec<String> {
	let mut output = Vec::new();
	for region in regions {
		if !output.contains(&region) {
			output.push(region);
		}
	}
	output
}
