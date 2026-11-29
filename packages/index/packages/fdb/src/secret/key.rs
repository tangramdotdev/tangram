use tangram_client::prelude::*;

#[derive(Clone, Debug)]
pub enum Key {
	Secret(tg::secret::Id),
}
