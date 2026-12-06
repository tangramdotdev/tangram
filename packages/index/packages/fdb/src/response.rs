use tangram_client::prelude::*;

#[derive(Clone)]
pub(super) enum Response {
	AggregateUsageOutput(tangram_index::usage::aggregate::Output),
	CleanOutput(tangram_index::clean::Output),
	ExpireUsageOutput(tangram_index::usage::expire::Output),
	Unit,
	UpdateOutput(tangram_index::update::Output),
	Usage(tangram_index::usage::Aggregate),
	Write(tg::Result<Vec<tangram_index::write::Output>>),
}
