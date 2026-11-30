use std::path::PathBuf;

#[derive(Clone, Debug)]
pub struct Event {
	pub cloned: bool,
	pub ignore_file: bool,
	pub kind: EventKind,
	pub paths: Vec<PathBuf>,
	pub rescan: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EventKind {
	Any,
	Create,
	Modify,
	Remove,
	Rename,
}

impl Event {
	#[must_use]
	pub fn new(kind: EventKind, paths: Vec<PathBuf>) -> Self {
		Self {
			cloned: false,
			ignore_file: false,
			kind,
			paths,
			rescan: false,
		}
	}

	#[must_use]
	pub fn rescan(paths: Vec<PathBuf>) -> Self {
		Self {
			cloned: false,
			ignore_file: false,
			kind: EventKind::Any,
			paths,
			rescan: true,
		}
	}
}
