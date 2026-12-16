use {
	super::{Project, position},
	crate::rename,
	tangram_client::prelude::*,
	tsrs_lsproto::{self as native, json::Json as _},
};

impl Project {
	pub(super) fn rename(&self, arg: rename::Arg) -> tg::Result<rename::Output> {
		self.with_language_service(&arg.module, |context, service| {
			let text_document = native::TextDocumentIdentifier {
				uri: Self::uri(&arg.module),
			};
			let mut params = native::RenameParams::default();
			params.new_name = arg.new_name;
			params.position = position(arg.position);
			params.text_document = text_document;
			let output = service
				.provide_rename(context, &params, None)
				.map_err(|error| {
					tg::error!(!error, "failed to get the javascript rename locations")
				})?;
			let edits = output
				.workspace_edit
				.map(|edit| {
					let mut edits = edit
						.changes
						.unwrap_or_default()
						.into_iter()
						.flat_map(|(uri, edits)| {
							edits.into_iter().map(move |edit| (uri.clone(), edit))
						})
						.collect::<Vec<_>>();
					for change in edit.document_changes.unwrap_or_default() {
						let change = change.text_document_edit.ok_or_else(|| {
							tg::error!("unsupported resource change in the javascript rename")
						})?;
						let uri = change.text_document.uri;
						for edit in change.edits {
							let edit = if let Some(edit) = edit.text_edit {
								edit
							} else if let Some(edit) = edit.annotated_text_edit {
								native::TextEdit::from_json(&edit.to_json()).map_err(|error| {
									tg::error!(!error, "failed to convert the annotated text edit")
								})?
							} else {
								return Err(tg::error!(
									"unsupported snippet edit in the javascript rename"
								));
							};
							edits.push((uri.clone(), edit));
						}
					}
					edits
						.into_iter()
						.map(|(uri, edit)| {
							let location = native::Location {
								range: edit.range,
								uri,
							};
							let location = Self::location(&location)?;
							let new_text = edit.new_text;
							let edit = rename::Data { location, new_text };
							Ok(edit)
						})
						.collect::<tg::Result<_>>()
				})
				.transpose()?;
			let output = rename::Output { edits };

			Ok(output)
		})
	}
}
