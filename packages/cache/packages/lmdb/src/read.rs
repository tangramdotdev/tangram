use {
	tangram_cache::{archive, index, log, object, permission},
	tangram_client::prelude::*,
};

pub(crate) type Receiver = tokio::sync::mpsc::Receiver<(Request, ResponseSender)>;
pub(crate) type ResponseSender = tokio::sync::oneshot::Sender<tg::Result<Response>>;
pub(crate) type Sender = tokio::sync::mpsc::Sender<(Request, ResponseSender)>;

pub(crate) enum Request {
	GetArchiveQueueItems(archive::queue::get::batch::Arg),
	GetFailedSyncsBatch(Vec<tg::sync::Key>, i64),
	GetIndexQueueItems(index::queue::get::batch::Arg),
	GetLogCacheEntries(log::cache::get::Arg),
	GetObjectCacheEntries(object::cache::get::Arg),
	GetPermissionsBatch(Vec<permission::Key>, i64),
	#[cfg(test)]
	GetTransactionId,
	TryGetArchiveQueueItem(archive::queue::get::Arg),
	TryGetIndexQueueItem(index::queue::get::Arg),
	TryGetLogEnd(tg::process::Id),
	TryGetLogLength(log::length::Arg),
	TryGetObject(object::get::Arg),
	TryGetObjectBatch(object::get::batch::Arg),
	TryReadLog(log::read::Arg),
}

pub(crate) enum Response {
	GetLogCacheEntries(Vec<log::cache::Entry>),
	GetArchiveQueueItems(Vec<archive::queue::Item>),
	GetFailedSyncsBatch(Vec<Option<i64>>),
	GetIndexQueueItems(Vec<index::queue::Item>),
	GetObjectCacheEntries(Vec<object::cache::Entry>),
	GetPermissionsBatch(Vec<Vec<permission::Entry>>),
	#[cfg(test)]
	GetTransactionId(u64),
	TryGetArchiveQueueItem(Option<archive::queue::Item>),
	TryGetIndexQueueItem(Option<index::queue::Item>),
	TryGetLogEnd(Option<tg::process::log::End>),
	TryGetLogLength(Option<u64>),
	TryGetObject(object::get::Output),
	TryGetObjectBatch(Vec<object::get::Output>),
	TryReadLog(Vec<log::read::Entry<'static>>),
}
