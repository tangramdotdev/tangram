use crate::prelude::*;

/// The sync that a sync joins.
#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum Join {
	/// The command sync of the attach that a nonce names.
	#[tangram_serialize(id = 0)]
	Attach(tg::process::Nonce),

	/// The long-lived push sync of a runner.
	#[tangram_serialize(id = 1)]
	Runner(tg::runner::Id),

	/// A sync named by its referent.
	#[tangram_serialize(id = 2)]
	Sync(tg::Referent<tg::sync::Id>),
}

impl Join {
	/// Get the runner ID, if the join names a runner sync.
	#[must_use]
	pub fn runner(&self) -> Option<&tg::runner::Id> {
		match self {
			Self::Runner(runner) => Some(runner),
			Self::Attach(_) | Self::Sync(_) => None,
		}
	}

	/// Get the sync's referent, if the join names one.
	#[must_use]
	pub fn sync(&self) -> Option<&tg::Referent<tg::sync::Id>> {
		match self {
			Self::Attach(_) | Self::Runner(_) => None,
			Self::Sync(sync) => Some(sync),
		}
	}
}
