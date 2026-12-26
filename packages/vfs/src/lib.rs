use {
	bytes::Bytes,
	deser::adapters::{BytesFallback, IntSeq},
	futures::Future,
	std::io::Error,
	std::os::fd::OwnedFd,
};

#[doc(hidden)]
pub mod cache;
#[cfg(target_os = "linux")]
pub mod fuse;
pub mod nfs;
#[cfg(target_os = "macos")]
pub mod proxy;
#[cfg(target_os = "linux")]
pub mod virtiofs;

pub const ROOT_NODE_ID: u64 = 1;

pub const UNKNOWN_INODE: u64 = 0xffff_ffff;

#[must_use]
pub fn readdir_inode(node: u64) -> u64 {
	if node == 0 { UNKNOWN_INODE } else { node }
}

pub type Result<T> = std::io::Result<T>;

/// A VFS operation. Each entry returned by `ReadDirPlus` owns a lookup reference that the caller must release with `Forget`.
#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub enum Request {
	Close {
		handle: u64,
	},
	Forget {
		id: u64,
		nlookup: u64,
	},
	GetAttr {
		id: u64,
	},
	GetXattr {
		id: u64,
		name: String,
	},
	ListXattrs {
		id: u64,
	},
	Lookup {
		id: u64,
		name: String,
	},
	LookupAndRemember {
		id: u64,
		name: String,
	},
	LookupParent {
		id: u64,
	},
	Open {
		id: u64,
	},
	OpenDir {
		id: u64,
	},
	Read {
		handle: u64,
		position: u64,
		length: u64,
	},
	ReadDir {
		handle: u64,
		length: u64,
		offset: u64,
	},
	ReadDirPlus {
		handle: u64,
		length: u64,
		offset: u64,
	},
	ReadLink {
		id: u64,
	},
	Remember {
		id: u64,
	},
}

#[derive(Debug, deser::Deserialize, deser::Serialize)]
pub enum Response {
	GetAttr {
		attrs: Attrs,
	},
	GetXattr {
		#[deser(as = Option<BytesFallback<IntSeq>>)]
		value: Option<Bytes>,
	},
	ListXattrs {
		names: Vec<String>,
	},
	Lookup {
		attrs: Option<Attrs>,
		id: Option<u64>,
		immutable: bool,
	},
	LookupParent {
		id: u64,
	},
	Open {
		#[deser(skip)]
		backing_fd: Option<OwnedFd>,

		handle: u64,
	},
	OpenDir {
		handle: u64,
		/// Whether the directory contents are immutable.
		immutable: bool,
	},
	Read {
		#[deser(as = BytesFallback<IntSeq>)]
		bytes: Bytes,
	},
	ReadDir {
		entries: Vec<(String, u64, EntryKind)>,
	},
	ReadDirPlus {
		entries: Vec<(String, u64, Attrs)>,
	},
	ReadLink {
		#[deser(as = BytesFallback<IntSeq>)]
		target: Bytes,
	},
	Unit,
}

#[derive(Clone, Copy, Debug, deser::Deserialize, deser::Serialize)]
pub enum EntryKind {
	File,
	Directory,
	Symlink,
}

#[derive(Clone, Copy, Debug, deser::Deserialize, deser::Serialize)]
pub struct Attrs {
	pub atime: Timestamp,
	pub cacheable: bool,
	pub ctime: Timestamp,
	pub gid: u32,
	pub inner: AttrsInner,
	pub mtime: Timestamp,
	pub uid: u32,
}

#[derive(Clone, Copy, Debug, deser::Deserialize, deser::Serialize)]
pub enum AttrsInner {
	File { executable: bool, size: u64 },
	Directory,
	Symlink { size: u64 },
}

#[derive(Clone, Copy, Debug, Default, deser::Deserialize, deser::Serialize)]
pub struct Timestamp {
	pub secs: u64,
	pub nanos: u32,
}

/// A virtual filesystem provider.
pub trait Provider {
	fn handle_batch(
		&self,
		requests: Vec<Request>,
	) -> impl Future<Output = Vec<Result<Response>>> + Send;

	fn handle_batch_sync(&self, requests: Vec<Request>) -> Vec<Result<Response>>;

	/// Determine whether the provider supports directory reads without open handles.
	#[must_use]
	fn supports_no_opendir(&self) -> bool {
		false
	}

	/// Close an open file or directory handle.
	fn close(&self, handle: u64) -> impl Future<Output = ()> + Send
	where
		Self: Sync,
	{
		async move {
			let _ = self.handle_batch(vec![Request::Close { handle }]).await;
		}
	}

	/// Close an open file or directory handle synchronously.
	fn close_sync(&self, handle: u64) {
		let _ = self.handle_batch_sync(vec![Request::Close { handle }]);
	}

	/// Get the attributes for a node.
	fn getattr(&self, id: u64) -> impl Future<Output = Result<Attrs>> + Send
	where
		Self: Sync,
	{
		async move {
			let response = self
				.handle_batch(vec![Request::GetAttr { id }])
				.await
				.into_iter()
				.next()
				.ok_or_else(|| Error::other("expected exactly one response"))??;
			match response {
				Response::GetAttr { attrs } => Ok(attrs),
				_ => Err(Error::other("unexpected response variant")),
			}
		}
	}

	/// Get the attributes for a node synchronously.
	fn getattr_sync(&self, id: u64) -> Result<Attrs> {
		let response = self
			.handle_batch_sync(vec![Request::GetAttr { id }])
			.into_iter()
			.next()
			.ok_or_else(|| Error::other("expected exactly one response"))??;
		match response {
			Response::GetAttr { attrs } => Ok(attrs),
			_ => Err(Error::other("unexpected response variant")),
		}
	}

	/// Get the value for an extended attribute for a node.
	fn getxattr(&self, id: u64, name: &str) -> impl Future<Output = Result<Option<Bytes>>> + Send
	where
		Self: Sync,
	{
		let name = name.to_owned();
		async move {
			let response = self
				.handle_batch(vec![Request::GetXattr { id, name }])
				.await
				.into_iter()
				.next()
				.ok_or_else(|| Error::other("expected exactly one response"))??;
			match response {
				Response::GetXattr { value } => Ok(value),
				_ => Err(Error::other("unexpected response variant")),
			}
		}
	}

	/// Get the value for an extended attribute for a node synchronously.
	fn getxattr_sync(&self, id: u64, name: &str) -> Result<Option<Bytes>> {
		let response = self
			.handle_batch_sync(vec![Request::GetXattr {
				id,
				name: name.to_owned(),
			}])
			.into_iter()
			.next()
			.ok_or_else(|| Error::other("expected exactly one response"))??;
		match response {
			Response::GetXattr { value } => Ok(value),
			_ => Err(Error::other("unexpected response variant")),
		}
	}

	/// List extended attributes for a node.
	fn listxattrs(&self, id: u64) -> impl Future<Output = Result<Vec<String>>> + Send
	where
		Self: Sync,
	{
		async move {
			let response = self
				.handle_batch(vec![Request::ListXattrs { id }])
				.await
				.into_iter()
				.next()
				.ok_or_else(|| Error::other("expected exactly one response"))??;
			match response {
				Response::ListXattrs { names } => Ok(names),
				_ => Err(Error::other("unexpected response variant")),
			}
		}
	}

	/// List extended attributes for a node synchronously.
	fn listxattrs_sync(&self, id: u64) -> Result<Vec<String>> {
		let response = self
			.handle_batch_sync(vec![Request::ListXattrs { id }])
			.into_iter()
			.next()
			.ok_or_else(|| Error::other("expected exactly one response"))??;
		match response {
			Response::ListXattrs { names } => Ok(names),
			_ => Err(Error::other("unexpected response variant")),
		}
	}

	/// Look up a node.
	fn lookup(&self, id: u64, name: &str) -> impl Future<Output = Result<Option<u64>>> + Send
	where
		Self: Sync,
	{
		let name = name.to_owned();
		async move {
			let response = self
				.handle_batch(vec![Request::Lookup { id, name }])
				.await
				.into_iter()
				.next()
				.ok_or_else(|| Error::other("expected exactly one response"))??;
			match response {
				Response::Lookup { id, .. } => Ok(id),
				_ => Err(Error::other("unexpected response variant")),
			}
		}
	}

	/// Look up a node synchronously.
	fn lookup_sync(&self, id: u64, name: &str) -> Result<Option<u64>> {
		let response = self
			.handle_batch_sync(vec![Request::Lookup {
				id,
				name: name.to_owned(),
			}])
			.into_iter()
			.next()
			.ok_or_else(|| Error::other("expected exactly one response"))??;
		match response {
			Response::Lookup { id, .. } => Ok(id),
			_ => Err(Error::other("unexpected response variant")),
		}
	}

	/// Look up a node and atomically acquire one kernel lookup reference.
	fn lookup_and_remember(
		&self,
		id: u64,
		name: &str,
	) -> impl Future<Output = Result<Option<(u64, Attrs)>>> + Send
	where
		Self: Sync,
	{
		let name = name.to_owned();
		async move {
			let response = self
				.handle_batch(vec![Request::LookupAndRemember { id, name }])
				.await
				.into_iter()
				.next()
				.ok_or_else(|| Error::other("expected exactly one response"))??;
			match response {
				Response::Lookup { attrs, id, .. } => match (attrs, id) {
					(Some(attrs), Some(id)) => Ok(Some((id, attrs))),
					(None, None) => Ok(None),
					_ => Err(Error::other("invalid lookup-and-remember response")),
				},
				_ => Err(Error::other("unexpected response variant")),
			}
		}
	}

	/// Look up a node and atomically acquire one kernel lookup reference synchronously.
	fn lookup_and_remember_sync(&self, id: u64, name: &str) -> Result<Option<(u64, Attrs)>> {
		let response = self
			.handle_batch_sync(vec![Request::LookupAndRemember {
				id,
				name: name.to_owned(),
			}])
			.into_iter()
			.next()
			.ok_or_else(|| Error::other("expected exactly one response"))??;
		match response {
			Response::Lookup { attrs, id, .. } => match (attrs, id) {
				(Some(attrs), Some(id)) => Ok(Some((id, attrs))),
				(None, None) => Ok(None),
				_ => Err(Error::other("invalid lookup-and-remember response")),
			},
			_ => Err(Error::other("unexpected response variant")),
		}
	}

	/// Look up a node's parent.
	fn lookup_parent(&self, id: u64) -> impl Future<Output = Result<u64>> + Send
	where
		Self: Sync,
	{
		async move {
			let response = self
				.handle_batch(vec![Request::LookupParent { id }])
				.await
				.into_iter()
				.next()
				.ok_or_else(|| Error::other("expected exactly one response"))??;
			match response {
				Response::LookupParent { id } => Ok(id),
				_ => Err(Error::other("unexpected response variant")),
			}
		}
	}

	/// Look up a node's parent synchronously.
	fn lookup_parent_sync(&self, id: u64) -> Result<u64> {
		let response = self
			.handle_batch_sync(vec![Request::LookupParent { id }])
			.into_iter()
			.next()
			.ok_or_else(|| Error::other("expected exactly one response"))??;
		match response {
			Response::LookupParent { id } => Ok(id),
			_ => Err(Error::other("unexpected response variant")),
		}
	}

	/// Record one kernel lookup reference for a node.
	fn remember_sync(&self, id: u64) {
		let _ = self.handle_batch_sync(vec![Request::Remember { id }]);
	}

	/// Drop kernel lookup references for a node.
	fn forget_sync(&self, id: u64, nlookup: u64) {
		let _ = self.handle_batch_sync(vec![Request::Forget { id, nlookup }]);
	}

	/// Open a file.
	fn open(&self, id: u64) -> impl Future<Output = Result<u64>> + Send
	where
		Self: Sync,
	{
		async move {
			let response = self
				.handle_batch(vec![Request::Open { id }])
				.await
				.into_iter()
				.next()
				.ok_or_else(|| Error::other("expected exactly one response"))??;
			match response {
				Response::Open { handle, .. } => Ok(handle),
				_ => Err(Error::other("unexpected response variant")),
			}
		}
	}

	/// Open a file synchronously.
	fn open_sync(&self, id: u64) -> Result<(u64, Option<OwnedFd>)> {
		let response = self
			.handle_batch_sync(vec![Request::Open { id }])
			.into_iter()
			.next()
			.ok_or_else(|| Error::other("expected exactly one response"))??;
		match response {
			Response::Open { handle, backing_fd } => Ok((handle, backing_fd)),
			_ => Err(Error::other("unexpected response variant")),
		}
	}

	/// Open a directory.
	fn opendir(&self, id: u64) -> impl Future<Output = Result<u64>> + Send
	where
		Self: Sync,
	{
		async move {
			let response = self
				.handle_batch(vec![Request::OpenDir { id }])
				.await
				.into_iter()
				.next()
				.ok_or_else(|| Error::other("expected exactly one response"))??;
			match response {
				Response::OpenDir { handle, .. } => Ok(handle),
				_ => Err(Error::other("unexpected response variant")),
			}
		}
	}

	/// Open a directory synchronously.
	fn opendir_sync(&self, id: u64) -> Result<u64> {
		let response = self
			.handle_batch_sync(vec![Request::OpenDir { id }])
			.into_iter()
			.next()
			.ok_or_else(|| Error::other("expected exactly one response"))??;
		match response {
			Response::OpenDir { handle, .. } => Ok(handle),
			_ => Err(Error::other("unexpected response variant")),
		}
	}

	/// Read from a file.
	fn read(
		&self,
		handle: u64,
		position: u64,
		length: u64,
	) -> impl Future<Output = Result<Bytes>> + Send
	where
		Self: Sync,
	{
		async move {
			let response = self
				.handle_batch(vec![Request::Read {
					handle,
					position,
					length,
				}])
				.await
				.into_iter()
				.next()
				.ok_or_else(|| Error::other("expected exactly one response"))??;
			match response {
				Response::Read { bytes } => Ok(bytes),
				_ => Err(Error::other("unexpected response variant")),
			}
		}
	}

	/// Read from a file synchronously.
	fn read_sync(&self, handle: u64, position: u64, length: u64) -> Result<Bytes> {
		let response = self
			.handle_batch_sync(vec![Request::Read {
				handle,
				position,
				length,
			}])
			.into_iter()
			.next()
			.ok_or_else(|| Error::other("expected exactly one response"))??;
		match response {
			Response::Read { bytes } => Ok(bytes),
			_ => Err(Error::other("unexpected response variant")),
		}
	}

	/// Read from a directory.
	fn readdir(
		&self,
		handle: u64,
		offset: u64,
		length: u64,
	) -> impl Future<Output = Result<Vec<(String, u64, EntryKind)>>> + Send
	where
		Self: Sync,
	{
		async move {
			let response = self
				.handle_batch(vec![Request::ReadDir {
					handle,
					length,
					offset,
				}])
				.await
				.into_iter()
				.next()
				.ok_or_else(|| Error::other("expected exactly one response"))??;
			match response {
				Response::ReadDir { entries } => Ok(entries),
				_ => Err(Error::other("unexpected response variant")),
			}
		}
	}

	/// Read from a directory synchronously.
	fn readdir_sync(
		&self,
		handle: u64,
		offset: u64,
		length: u64,
	) -> Result<Vec<(String, u64, EntryKind)>> {
		let response = self
			.handle_batch_sync(vec![Request::ReadDir {
				handle,
				length,
				offset,
			}])
			.into_iter()
			.next()
			.ok_or_else(|| Error::other("expected exactly one response"))??;
		match response {
			Response::ReadDir { entries } => Ok(entries),
			_ => Err(Error::other("unexpected response variant")),
		}
	}

	/// Read from a directory without an open handle.
	fn readdir_node(
		&self,
		id: u64,
		offset: u64,
		length: u64,
	) -> impl Future<Output = Result<Vec<(String, u64, EntryKind)>>> + Send
	where
		Self: Sync,
	{
		async move {
			let handle = self.opendir(id).await?;
			let result = self.readdir(handle, offset, length).await;
			self.close(handle).await;

			result
		}
	}

	/// Read from a directory without an open handle synchronously.
	fn readdir_node_sync(
		&self,
		id: u64,
		offset: u64,
		length: u64,
	) -> Result<Vec<(String, u64, EntryKind)>> {
		let handle = self.opendir_sync(id)?;
		let result = self.readdir_sync(handle, offset, length);
		self.close_sync(handle);

		result
	}

	/// Read from a directory with attributes.
	fn readdirplus(
		&self,
		handle: u64,
		offset: u64,
		length: u64,
	) -> impl Future<Output = Result<Vec<(String, u64, Attrs)>>> + Send
	where
		Self: Sync,
	{
		async move {
			let response = self
				.handle_batch(vec![Request::ReadDirPlus {
					handle,
					length,
					offset,
				}])
				.await
				.into_iter()
				.next()
				.ok_or_else(|| Error::other("expected exactly one response"))??;
			match response {
				Response::ReadDirPlus { entries } => Ok(entries),
				_ => Err(Error::other("unexpected response variant")),
			}
		}
	}

	/// Read from a directory with attributes synchronously.
	fn readdirplus_sync(
		&self,
		handle: u64,
		offset: u64,
		length: u64,
	) -> Result<Vec<(String, u64, Attrs)>> {
		let response = self
			.handle_batch_sync(vec![Request::ReadDirPlus {
				handle,
				length,
				offset,
			}])
			.into_iter()
			.next()
			.ok_or_else(|| Error::other("expected exactly one response"))??;
		match response {
			Response::ReadDirPlus { entries } => Ok(entries),
			_ => Err(Error::other("unexpected response variant")),
		}
	}

	/// Read from a directory with attributes without an open handle.
	fn readdirplus_node(
		&self,
		id: u64,
		offset: u64,
		length: u64,
	) -> impl Future<Output = Result<Vec<(String, u64, Attrs)>>> + Send
	where
		Self: Sync,
	{
		async move {
			let handle = self.opendir(id).await?;
			let result = self.readdirplus(handle, offset, length).await;
			self.close(handle).await;

			result
		}
	}

	/// Read from a directory with attributes without an open handle synchronously.
	fn readdirplus_node_sync(
		&self,
		id: u64,
		offset: u64,
		length: u64,
	) -> Result<Vec<(String, u64, Attrs)>> {
		let handle = self.opendir_sync(id)?;
		let result = self.readdirplus_sync(handle, offset, length);
		self.close_sync(handle);

		result
	}

	/// Read from a symlink.
	fn readlink(&self, id: u64) -> impl Future<Output = Result<Bytes>> + Send
	where
		Self: Sync,
	{
		async move {
			let response = self
				.handle_batch(vec![Request::ReadLink { id }])
				.await
				.into_iter()
				.next()
				.ok_or_else(|| Error::other("expected exactly one response"))??;
			match response {
				Response::ReadLink { target } => Ok(target),
				_ => Err(Error::other("unexpected response variant")),
			}
		}
	}

	/// Read from a symlink synchronously.
	fn readlink_sync(&self, id: u64) -> Result<Bytes> {
		let response = self
			.handle_batch_sync(vec![Request::ReadLink { id }])
			.into_iter()
			.next()
			.ok_or_else(|| Error::other("expected exactly one response"))??;
		match response {
			Response::ReadLink { target } => Ok(target),
			_ => Err(Error::other("unexpected response variant")),
		}
	}
}

impl Attrs {
	#[must_use]
	pub fn new(inner: AttrsInner) -> Self {
		Self {
			atime: Timestamp::default(),
			cacheable: true,
			ctime: Timestamp::default(),
			gid: rustix::process::getgid().as_raw(),
			inner,
			mtime: Timestamp::default(),
			uid: rustix::process::getuid().as_raw(),
		}
	}

	#[must_use]
	pub fn cacheable(mut self, cacheable: bool) -> Self {
		self.cacheable = cacheable;
		self
	}
}
