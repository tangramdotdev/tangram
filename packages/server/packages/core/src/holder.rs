use {futures::stream::BoxStream, tangram_client::prelude::*};
mod replies;

pub use self::replies::{Begin, Replies};

pub struct Arg<'a, Request> {
	/// The prefix of the names of the checkpoints that the request hits, such as `process.get`, which hits `process.get.index` after each read of the item from the index and `process.get.index.required` when a reply requires the index.
	pub checkpoint: Option<&'static str>,

	/// The time until which a read waits for the holder's reply, and a write waits for the holder of an item that the index does not have.
	pub deadline: tokio::time::Instant,

	/// Whether to wait for indexing, and then for a holder until the deadline, if the index does not have the item.
	pub exhaustive: bool,

	/// The ID of the request, which every copy of the request carries, so that the holder acts on the request once however many copies reach it.
	pub id: String,

	/// Whether the request is a read or a write, which decides whether the index answers when the holder does not.
	pub mode: Mode,

	/// The retry and timeout of the request to the holder.
	pub options: crate::control::Options,

	pub request: Request,

	/// The status wakeups, each of which reads the item from the index again and sends the request again, because the item may have a new holder.
	pub wakeups: &'a mut BoxStream<'static, ()>,
}

pub struct Output<Indexed, Reply> {
	/// The item in the index, if it was read.
	pub indexed: Option<Indexed>,

	/// The holder's reply, if the holder replied before the index answered.
	pub reply: Option<tg::Result<Reply>>,

	/// Whether a status wakeup arrived during the request, so that a caller that follows the item reads again instead of waiting for the next wakeup.
	pub woken: bool,
}

/// Whether a request to a holder is a read or a write.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Mode {
	/// A read, which the index answers for a holder that does not reply by the deadline.
	Read,

	/// A write, which only the holder's reply, a terminal state, or a missing item ends.
	Write,
}
