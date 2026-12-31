use {foundationdb_tuple as fdbt, num_traits::ToPrimitive as _, tangram_client::prelude::*};

#[derive(Debug)]
pub enum Key<'a> {
	ArchiveQueue {
		indexer: &'a tg::indexer::Id,
		sequence: u64,
	},
	IndexQueue {
		queue: &'a tangram_cache::index::queue::Id,
		sequence: u64,
	},
	Log(crate::log::Key<'a>),
	LogCache(tangram_cache::log::cache::Entry),
	Object(crate::object::Key<'a>),
	ObjectCache(tangram_cache::object::cache::Entry),
	Permission(&'a [u8]),
	PermissionExpiration(i64, &'a [u8]),
}

#[derive(Clone, Copy, Debug, PartialEq, num_derive::FromPrimitive, num_derive::ToPrimitive)]
#[repr(u8)]
pub enum Kind {
	ArchiveQueue = 7,
	IndexQueue = 8,
	LogCache = 9,
	LogEnd = 6,
	LogEntry = 2,
	LogStreamPosition = 3,
	Object = 0,
	ObjectCache = 5,
	Permission = 10,
	PermissionExpiration = 11,
}

impl fdbt::TuplePack for Key<'_> {
	fn pack<W: std::io::Write>(
		&self,
		writer: &mut W,
		tuple_depth: fdbt::TupleDepth,
	) -> std::io::Result<fdbt::VersionstampOffset> {
		match self {
			Self::ArchiveQueue { indexer, sequence } => (
				Kind::ArchiveQueue.to_i32().unwrap(),
				indexer.to_bytes().as_ref(),
				sequence,
			)
				.pack(writer, tuple_depth),
			Self::IndexQueue { queue, sequence } => (
				Kind::IndexQueue.to_i32().unwrap(),
				queue.to_bytes().as_ref(),
				sequence,
			)
				.pack(writer, tuple_depth),
			Self::LogCache(entry) => (
				Kind::LogCache.to_i32().unwrap(),
				entry.partition,
				entry.expires_at,
				entry.process.to_bytes().as_ref(),
			)
				.pack(writer, tuple_depth),
			Self::Log(crate::log::Key::End { position, process }) => (
				Kind::LogEnd.to_i32().unwrap(),
				process.to_bytes().as_ref(),
				position,
			)
				.pack(writer, tuple_depth),
			Self::Log(crate::log::Key::Entry { position, process }) => (
				Kind::LogEntry.to_i32().unwrap(),
				process.to_bytes().as_ref(),
				position,
			)
				.pack(writer, tuple_depth),
			Self::Log(crate::log::Key::StreamPosition {
				position,
				process,
				stream: tg::process::stdio::Stream::Stderr,
			}) => (
				Kind::LogStreamPosition.to_i32().unwrap(),
				process.to_bytes().as_ref(),
				2,
				position,
			)
				.pack(writer, tuple_depth),
			Self::Log(crate::log::Key::StreamPosition {
				position,
				process,
				stream: tg::process::stdio::Stream::Stdin,
			}) => {
				let _ = (position, process);
				Err(std::io::Error::new(
					std::io::ErrorKind::InvalidInput,
					"invalid stdio stream",
				))
			},
			Self::Log(crate::log::Key::StreamPosition {
				position,
				process,
				stream: tg::process::stdio::Stream::Stdout,
			}) => (
				Kind::LogStreamPosition.to_i32().unwrap(),
				process.to_bytes().as_ref(),
				1,
				position,
			)
				.pack(writer, tuple_depth),
			Self::Object(crate::object::Key::Object(id)) => {
				(Kind::Object.to_i32().unwrap(), id.to_bytes().as_ref()).pack(writer, tuple_depth)
			},
			Self::ObjectCache(entry) => (
				Kind::ObjectCache.to_i32().unwrap(),
				entry.partition,
				entry.cache.as_slice(),
			)
				.pack(writer, tuple_depth),
			Self::Permission(key) => {
				(Kind::Permission.to_i32().unwrap(), *key).pack(writer, tuple_depth)
			},
			Self::PermissionExpiration(expires_at, key) => (
				Kind::PermissionExpiration.to_i32().unwrap(),
				*expires_at,
				*key,
			)
				.pack(writer, tuple_depth),
		}
	}
}
