use {indoc::indoc, tangram_client::prelude::*};

mod lock;
mod unchanged;

pub use self::{
	lock::strip_lock,
	unchanged::{
		PathChange, directory_unchanged, directory_unchanged_with_ignorer, path_change,
		path_unchanged,
	},
};

/// Create the ignorer for check-ins.
pub fn create_ignorer() -> tg::Result<tangram_ignore::Ignorer> {
	let file_names = vec![".tangramignore".into(), ".gitignore".into()];
	let global = indoc!(
		"
			.DS_Store
			.git
			.tangram
			tangram.lock
			*.tg.*.lock
			*.tgi.*.lock
		"
	);
	tangram_ignore::Ignorer::new(file_names, Some(global))
		.map_err(|error| tg::error!(!error, "failed to create the matcher"))
}
