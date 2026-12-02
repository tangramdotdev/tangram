use {
	futures::{
		FutureExt as _, StreamExt as _,
		future::BoxFuture,
		stream::{self, BoxStream},
	},
	num::ToPrimitive as _,
	std::{
		collections::{BTreeSet, VecDeque},
		io::SeekFrom,
	},
	tangram_cache::log,
	tangram_client as tg,
	tangram_futures::read::Ext as _,
	tangram_server_core::Session,
	tangram_server_log_common::Index,
	tokio::io::{AsyncReadExt as _, AsyncSeekExt as _},
};

/// The component.
#[derive(Clone, Default)]
pub struct Component {}

enum Inner {
	Blob(BlobInner),
	Cache(CacheInner),
	Empty,
}

struct BlobInner {
	entry: usize,
	index: Index,
	reader: tangram_server_core::read::Reader,
}

struct CacheInner {
	process: tg::process::Id,
	session: Session,
	tokens: Vec<tg::authorization::Token>,
}

impl Component {
	#[must_use]
	pub fn new() -> Self {
		Self::default()
	}

	pub(crate) async fn read_log_index_from_blob(
		reader: &mut tangram_server_core::read::Reader,
	) -> tg::Result<Index> {
		let version = reader
			.read_u8()
			.await
			.map_err(|error| tg::error!(!error, "failed to read u8"))?;
		if version != 0 {
			return Err(tg::error!("expected a 0 byte"));
		}

		let index_length = reader
			.read_uvarint()
			.await
			.map_err(|error| tg::error!(!error, "expected a uvarint"))?;
		let mut index = vec![0u8; index_length.to_usize().unwrap()];
		reader
			.read_exact(&mut index)
			.await
			.map_err(|error| tg::error!(!error, "failed to read the log index"))?;

		let mut index = tangram_serialize::from_slice::<Index>(&index)
			.map_err(|error| tg::error!(!error, "failed to deserialize the index"))?;

		let position = reader
			.stream_position()
			.await
			.map_err(|error| tg::error!(!error, "failed to get the stream position"))?;

		for entry in &mut index.entries {
			entry.blob_position += position;
		}

		Ok(index)
	}

	pub(crate) async fn process_log_stream(
		&self,
		session: &Session,
		id: &tg::process::Id,
		arg: &mut tg::process::stdio::read::Arg,
		mut end: Option<tg::process::stdio::End>,
		streams: BTreeSet<tg::process::stdio::Stream>,
	) -> tg::Result<(
		Option<tg::process::stdio::End>,
		BoxStream<'static, tg::Result<tg::process::stdio::Chunk>>,
	)> {
		if streams.is_empty() {
			return Err(tg::error!("expected at least one log stream"));
		}
		if streams.len() > 2 {
			return Err(tg::error!("invalid log streams"));
		}
		if streams.contains(&tg::process::stdio::Stream::Stdin) {
			return Err(tg::error!("invalid stdio stream"));
		}
		let tokens = arg.tokens.local_authorization();
		let mut inner = if end.as_ref().is_some_and(|end| end.combined_position == 0) {
			Self::authorize_process_log(session, id, tokens).await?;
			Inner::Empty
		} else {
			let output = session
				.server
				.components
				.process
				.try_get_process_local(session, id, false, false, tokens)
				.await?
				.ok_or_else(|| tg::error!("expected the process to exist"))?;

			if let Some(log) = output.data.log {
				let blob = tg::Blob::with_referent(log);
				let mut reader = session.server.components.read.reader(session, blob).await?;
				let index = Self::read_log_index_from_blob(&mut reader).await?;
				Inner::Blob(BlobInner {
					entry: 0,
					index,
					reader,
				})
			} else {
				Self::authorize_process_log(session, id, tokens).await?;
				Inner::Cache(CacheInner {
					process: id.clone(),
					session: session.clone(),
					tokens: tokens.to_vec(),
				})
			}
		};

		// Resolve the requested window against the current log length.
		let mut log_length = inner
			.try_get_length(&streams)
			.await
			.map_err(|error| tg::error!(!error, "failed to get the log length"))?;
		if log_length.is_none() && inner.try_switch_to_blob().await? {
			log_length = inner
				.try_get_length(&streams)
				.await
				.map_err(|error| tg::error!(!error, "failed to get the log length"))?;
		}
		// Recover the final positions from the finished log when no cached marker remains.
		if end.is_none()
			&& let Inner::Blob(inner) = &mut inner
		{
			let stderr = tg::process::stdio::Stream::Stderr;
			let stdout = tg::process::stdio::Stream::Stdout;
			let stderr_position = inner
				.try_get_length(&BTreeSet::from([stderr]))
				.await?
				.unwrap();
			let stdout_position = inner
				.try_get_length(&BTreeSet::from([stdout]))
				.await?
				.unwrap();
			end = Some(tg::process::stdio::End {
				combined_position: stderr_position + stdout_position,
				stream_positions: [(stderr, stderr_position), (stdout, stdout_position)].into(),
			});
		}

		let mut position = match arg.position.unwrap_or(SeekFrom::Start(0)) {
			SeekFrom::Start(position) => position,
			SeekFrom::Current(_) => {
				return Err(tg::error!("SeekFrom::Current is not supported"));
			},
			SeekFrom::End(offset) => {
				let length = log_length.unwrap_or_default();
				if offset >= 0 {
					length.saturating_add(offset.to_u64().unwrap())
				} else {
					length.saturating_sub(offset.unsigned_abs())
				}
			},
		};

		// Clip at EOF only when completion rules out further writes.
		if end.is_some()
			&& let Some(length) = &mut arg.length
			&& *length < 0
		{
			let end = position.min(log_length.unwrap_or_default());
			*length = length.saturating_add_unsigned(position - end).min(0);
			position = end;
		}
		arg.position = Some(SeekFrom::Start(position));

		struct State {
			entries: VecDeque<log::read::Entry<'static>>,
			inner: Inner,
			log_length: Option<u64>,
			position: u64,
			remaining: Option<u64>,
			reverse: bool,
			size: u64,
			streams: BTreeSet<tg::process::stdio::Stream>,
		}

		let size = arg
			.size
			.unwrap_or(session.server.config.process.default_log_read_size);
		let state = State {
			entries: VecDeque::new(),
			inner,
			log_length,
			position,
			remaining: arg.length.map(i64::unsigned_abs),
			reverse: arg.length.is_some_and(|length| length < 0),
			size,
			streams,
		};

		let stream = stream::try_unfold(state, async move |mut state| {
			if state.remaining == Some(0) {
				return Ok(None);
			}
			if state.entries.is_empty() {
				if state.reverse && state.position == 0 {
					return Ok(None);
				}

				if !state.reverse
					&& state
						.log_length
						.is_some_and(|length| length <= state.position)
				{
					return Ok(None);
				}

				let mut length = state.size;
				if let Some(remaining) = state.remaining {
					length = length.min(remaining);
				}
				let position = if state.reverse {
					length = length.min(state.position);
					state.position - length
				} else {
					state.position
				};

				state.entries = state
					.inner
					.try_read(position, length, &state.streams)
					.await?
					.into();

				if state.entries.is_empty() && state.inner.try_switch_to_blob().await? {
					state.entries = state
						.inner
						.try_read(position, length, &state.streams)
						.await?
						.into();
				}

				// A reverse read must reach its cursor before yielding any part of the window.
				if state.reverse
					&& state.entries.back().is_some_and(|entry| {
						entry_position(entry, &state.streams) + entry.bytes.len().to_u64().unwrap()
							< state.position
					}) {
					return Ok(None);
				}

				let boundary = if state.reverse {
					state.entries.front()
				} else {
					state.entries.back()
				};
				state.position = boundary.map_or_default(|entry| {
					let position = entry_position(entry, &state.streams);
					if state.reverse {
						position
					} else {
						position + entry.bytes.len().to_u64().unwrap()
					}
				});
			}

			let Some(entry) = (if state.reverse {
				state.entries.pop_back()
			} else {
				state.entries.pop_front()
			}) else {
				return Ok(None);
			};
			let chunk = tg::process::stdio::Chunk {
				bytes: entry.bytes.into_owned().into(),
				combined_position: entry.position,
				stream: entry.stream,
				stream_position: entry.stream_position,
				timestamp: Some(entry.timestamp),
			};
			if let Some(remaining) = &mut state.remaining {
				*remaining -= chunk.bytes.len().to_u64().unwrap();
			}
			Ok(Some((chunk, state)))
		})
		.boxed();

		Ok((end, stream))
	}

	async fn authorize_process_log(
		session: &Session,
		id: &tg::process::Id,
		tokens: &[tg::authorization::Token],
	) -> tg::Result<()> {
		let permission = tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::NodeLogObjects,
		);
		let resource = tg::Referent::with_node_and_local_tokens(id.clone(), tokens.to_vec());
		let authorized = session
			.authorize(resource, permission)
			.await?
			.check_exhaustion()?;
		if !authorized.permissions.contains(permission) {
			return Err(tg::error!("unauthorized"));
		}

		Ok(())
	}
}

impl Inner {
	async fn try_read(
		&mut self,
		position: u64,
		length: u64,
		streams: &BTreeSet<tg::process::stdio::Stream>,
	) -> tg::Result<Vec<log::read::Entry<'static>>> {
		match self {
			Inner::Blob(inner) => inner.try_read(position, length, streams).await,
			Inner::Cache(inner) => inner.try_read(position, length, streams).await,
			Inner::Empty => Ok(Vec::new()),
		}
	}

	async fn try_get_length(
		&mut self,
		streams: &BTreeSet<tg::process::stdio::Stream>,
	) -> tg::Result<Option<u64>> {
		match self {
			Inner::Blob(inner) => inner.try_get_length(streams).await,
			Inner::Cache(inner) => inner.try_get_length(streams).await,
			Inner::Empty => Ok(Some(0)),
		}
	}

	async fn try_switch_to_blob(&mut self) -> tg::Result<bool> {
		let Inner::Cache(inner) = self else {
			return Ok(false);
		};
		let Some(output) = inner
			.session
			.server
			.components
			.process
			.try_get_process_local(&inner.session, &inner.process, false, false, &inner.tokens)
			.await?
		else {
			return Ok(false);
		};
		let Some(log) = output.data.log else {
			return Ok(false);
		};
		let blob = tg::Blob::with_referent(log);
		let mut reader = inner
			.session
			.server
			.components
			.read
			.reader(&inner.session, blob)
			.await?;
		let index = Component::read_log_index_from_blob(&mut reader).await?;
		*self = Inner::Blob(BlobInner {
			entry: 0,
			index,
			reader,
		});

		Ok(true)
	}
}

impl BlobInner {
	async fn try_read(
		&mut self,
		position: u64,
		mut length: u64,
		streams: &BTreeSet<tg::process::stdio::Stream>,
	) -> tg::Result<Vec<log::read::Entry<'static>>> {
		self.entry = if streams.len() > 1 {
			let index = self
				.index
				.entries
				.partition_point(|entry| entry.combined_position <= position);
			index.saturating_sub(1)
		} else {
			let stream = streams
				.iter()
				.next()
				.copied()
				.ok_or_else(|| tg::error!("expected at least one log stream"))?;
			match stream {
				tg::process::stdio::Stream::Stdout => {
					let index = self.index.stdout.partition_point(|&index| {
						self.index.entries[index as usize].stream_position <= position
					});
					index
						.checked_sub(1)
						.map_or(0, |index| self.index.stdout[index] as usize)
				},
				tg::process::stdio::Stream::Stderr => {
					let index = self.index.stderr.partition_point(|&index| {
						self.index.entries[index as usize].stream_position <= position
					});
					index
						.checked_sub(1)
						.map_or(0, |index| self.index.stderr[index] as usize)
				},
				tg::process::stdio::Stream::Stdin => {
					return Err(tg::error!("invalid stdio stream"));
				},
			}
		};

		let mut output = Vec::with_capacity(16);
		while length > 0 && self.entry < self.index.entries.len() {
			let mut entry = self.read_entry().await?;
			self.entry += 1;

			if !streams.contains(&entry.stream) {
				continue;
			}

			let offset = position
				.saturating_sub(entry_position(&entry, streams))
				.to_usize()
				.unwrap();
			let take = entry
				.bytes
				.len()
				.saturating_sub(offset)
				.min(length.to_usize().unwrap());
			if take == 0 {
				continue;
			}
			entry.bytes = entry.bytes[offset..offset + take].to_vec().into();
			entry.position += offset.to_u64().unwrap();
			entry.stream_position += offset.to_u64().unwrap();
			length -= take.to_u64().unwrap();
			output.push(entry);
		}
		Ok(output)
	}

	async fn try_get_length(
		&mut self,
		streams: &BTreeSet<tg::process::stdio::Stream>,
	) -> tg::Result<Option<u64>> {
		let last_index = if streams.len() > 1 {
			self.index.entries.len().checked_sub(1)
		} else {
			let stream = streams
				.iter()
				.next()
				.copied()
				.ok_or_else(|| tg::error!("expected at least one log stream"))?;
			match stream {
				tg::process::stdio::Stream::Stdout => self.index.stdout.last().map(|&i| i as usize),
				tg::process::stdio::Stream::Stderr => self.index.stderr.last().map(|&i| i as usize),
				tg::process::stdio::Stream::Stdin => {
					return Err(tg::error!("invalid stdio stream"));
				},
			}
		};
		let Some(last_index) = last_index else {
			return Ok(Some(0));
		};

		let saved = self.entry;
		self.entry = last_index;
		let entry = self.read_entry().await?;
		self.entry = saved;

		let position = entry_position(&entry, streams);
		Ok(Some(position + entry.bytes.len().to_u64().unwrap()))
	}

	async fn read_entry(&mut self) -> tg::Result<log::read::Entry<'static>> {
		let entry = self.index.entries[self.entry];
		self.reader
			.seek(SeekFrom::Start(entry.blob_position))
			.await
			.map_err(|error| tg::error!(!error, "failed to seek"))?;
		let mut bytes = vec![0u8; entry.blob_length.to_usize().unwrap()];
		self.reader
			.read_exact(&mut bytes)
			.await
			.map_err(|error| tg::error!(!error, "failed to read the log entry"))?;
		let entry: log::read::Entry<'_> = tangram_serialize::from_slice(&bytes)
			.map_err(|error| tg::error!(!error, "log blob is corrupted"))?;
		Ok(entry.into_static())
	}
}

impl CacheInner {
	async fn try_read(
		&self,
		position: u64,
		length: u64,
		streams: &BTreeSet<tg::process::stdio::Stream>,
	) -> tg::Result<Vec<log::read::Entry<'static>>> {
		let arg = log::read::Arg {
			length,
			position,
			process: self.process.clone(),
			streams: streams.clone(),
		};
		self.session
			.server
			.cache
			.try_read_log(arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to read the log"))
	}

	async fn try_get_length(
		&self,
		streams: &BTreeSet<tg::process::stdio::Stream>,
	) -> tg::Result<Option<u64>> {
		let arg = log::length::Arg {
			process: self.process.clone(),
			streams: streams.clone(),
		};
		self.session
			.server
			.cache
			.try_get_log_length(arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to read the log"))
	}
}

impl tangram_server_core::component::Lifecycle for Component {}

impl tangram_server_core::log::Component for Component {
	fn process_log_stream<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::process::Id,
		arg: &'a mut tg::process::stdio::read::Arg,
		end: Option<tg::process::stdio::End>,
		streams: BTreeSet<tg::process::stdio::Stream>,
	) -> BoxFuture<
		'a,
		tg::Result<(
			Option<tg::process::stdio::End>,
			BoxStream<'static, tg::Result<tg::process::stdio::Chunk>>,
		)>,
	> {
		self.process_log_stream(session, id, arg, end, streams)
			.boxed()
	}
}

fn entry_position(
	entry: &log::read::Entry<'_>,
	streams: &BTreeSet<tg::process::stdio::Stream>,
) -> u64 {
	if streams.len() > 1 {
		entry.position
	} else {
		entry.stream_position
	}
}
