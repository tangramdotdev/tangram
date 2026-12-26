use {
	std::{borrow::Cow, io::Cursor},
	tangram_cache::log,
	tangram_client::prelude::*,
	tangram_futures::{task::Task, write::Ext as _},
	tokio::io::AsyncWriteExt as _,
};

pub struct Writer<I> {
	entries: Vec<(tg::blob::Id, u64)>,
	index: Index,
	inner: Option<WriterInner>,
	instance: I,
	length: u64,
}

#[derive(Clone, Default, deser::Deserialize, deser::Serialize)]
pub struct Checkpoint {
	entries: Vec<(tg::blob::Id, u64)>,
	index: Index,
	length: u64,
}

struct WriterInner {
	input: tokio::io::DuplexStream,
	task: Task<tg::Result<tg::write::Output>>,
}

#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Index {
	#[tangram_serialize(id = 0)]
	pub entries: Vec<Entry>,

	#[tangram_serialize(id = 1)]
	pub stdout: Vec<u32>,

	#[tangram_serialize(id = 2)]
	pub stderr: Vec<u32>,
}

#[derive(
	Clone,
	Copy,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Entry {
	#[tangram_serialize(id = 0)]
	pub blob_position: u64,

	#[tangram_serialize(id = 1)]
	pub blob_length: u64,

	#[tangram_serialize(id = 2)]
	pub combined_position: u64,

	#[tangram_serialize(id = 3)]
	pub stream: tg::process::stdio::Stream,

	#[tangram_serialize(id = 4)]
	pub stream_position: u64,
}

impl<I> Writer<I>
where
	I: tg::Instance,
{
	#[must_use]
	pub fn new(instance: &I) -> Self {
		Self {
			entries: Vec::new(),
			index: Index::default(),
			inner: None,
			instance: instance.clone(),
			length: 0,
		}
	}

	#[must_use]
	pub fn resume(instance: &I, checkpoint: Checkpoint) -> Self {
		Self {
			entries: checkpoint.entries,
			index: checkpoint.index,
			inner: None,
			instance: instance.clone(),
			length: checkpoint.length,
		}
	}

	pub async fn write(&mut self, chunk: &tg::process::stdio::Chunk) -> tg::Result<()> {
		let timestamp = chunk
			.timestamp
			.ok_or_else(|| tg::error!("missing a log timestamp"))?;
		let entry = log::read::Entry {
			bytes: Cow::Borrowed(&chunk.bytes),
			position: chunk.combined_position,
			stream: chunk.stream,
			stream_position: chunk.stream_position,
			timestamp,
		};
		let bytes = tangram_serialize::to_vec(&entry)
			.map_err(|error| tg::error!(!error, "failed to serialize a log entry"))?;
		let length = u64::try_from(bytes.len()).unwrap();
		let entry = Entry {
			blob_length: length,
			blob_position: self.length,
			combined_position: chunk.combined_position,
			stream: chunk.stream,
			stream_position: chunk.stream_position,
		};
		let position = u32::try_from(self.index.entries.len())
			.map_err(|error| tg::error!(!error, "too many log entries"))?;
		match chunk.stream {
			tg::process::stdio::Stream::Stderr => self.index.stderr.push(position),
			tg::process::stdio::Stream::Stdin => return Err(tg::error!("invalid log stream")),
			tg::process::stdio::Stream::Stdout => self.index.stdout.push(position),
		}
		let inner = self.inner.get_or_insert_with(|| {
			let (input, reader) = tokio::io::duplex(64 * 1024);
			let instance = self.instance.clone();
			let task = Task::spawn(move |_| async move {
				let arg = tg::write::Arg {
					checkout_pointers: Some(true),
				};
				instance.write(arg, reader).await
			});
			WriterInner { input, task }
		});
		inner
			.input
			.write_all(&bytes)
			.await
			.map_err(|error| tg::error!(!error, "failed to write a log entry"))?;
		self.index.entries.push(entry);
		self.length += length;
		Ok(())
	}

	/// Seal the current segment so the next runner can append without copying earlier log bytes.
	pub async fn checkpoint(mut self) -> tg::Result<Checkpoint> {
		if let Some(WriterInner { input, task }) = self.inner {
			drop(input);
			let output = task
				.wait()
				.await
				.map_err(|error| tg::error!(!error, "the log blob write task panicked"))??;
			let previous = self.entries.iter().map(|(_, length)| length).sum::<u64>();
			self.entries.push((output.blob, self.length - previous));
		}
		Ok(Checkpoint {
			entries: self.entries,
			index: self.index,
			length: self.length,
		})
	}

	pub async fn end(self) -> tg::Result<Option<tg::blob::Id>> {
		let instance = self.instance.clone();
		let Checkpoint { entries, index, .. } = self.checkpoint().await?;
		if entries.is_empty() {
			return Ok(None);
		}
		let index = tangram_serialize::to_vec(&index)
			.map_err(|error| tg::error!(!error, "failed to serialize the log index"))?;
		let mut bytes = vec![0];
		bytes
			.write_uvarint(u64::try_from(index.len()).unwrap())
			.await
			.unwrap();
		bytes.extend_from_slice(&index);
		let header_length = u64::try_from(bytes.len()).unwrap();
		let arg = tg::write::Arg {
			checkout_pointers: Some(true),
		};
		let header = instance.write(arg, Cursor::new(bytes)).await?;
		let header = tg::blob::Child {
			blob: tg::Blob::with_id(header.blob),
			length: header_length,
		};
		let entries = entries.into_iter().map(|(id, length)| tg::blob::Child {
			blob: tg::Blob::with_id(id),
			length,
		});
		let children = std::iter::once(header).chain(entries).collect::<Vec<_>>();
		let blob = tg::blob::Builder::new().children(children).build();
		blob.store_with_instance(&instance).await?;
		let blob = blob.id();

		Ok(Some(blob))
	}
}
