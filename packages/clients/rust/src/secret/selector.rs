use crate::prelude::*;

pub type Selector = tg::Selector<tg::secret::Id>;

impl From<tg::secret::Id> for Selector {
	fn from(value: tg::secret::Id) -> Self {
		Self::Id(value)
	}
}
