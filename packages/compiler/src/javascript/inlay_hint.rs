use {
	super::{Project, position},
	crate::inlay_hint,
	tangram_client::prelude::*,
	tsrs_lsproto as native,
};

impl Project {
	pub(super) fn inlay_hint(&self, arg: &inlay_hint::Arg) -> tg::Result<inlay_hint::Output> {
		self.with_language_service(&arg.module, |context, service| {
			let range = native::Range {
				end: position(arg.range.end),
				start: position(arg.range.start),
			};
			let text_document = native::TextDocumentIdentifier {
				uri: Self::uri(&arg.module),
			};
			let mut params = native::InlayHintParams::default();
			params.range = range;
			params.text_document = text_document;
			let output = service
				.provide_inlay_hint(context, &params)
				.map_err(|error| tg::error!(!error, "failed to get javascript inlay hints"))?;
			let hints = output
				.inlay_hints
				.map(|hints| {
					hints
						.into_iter()
						.map(|hint| {
							let kind = hint
								.kind
								.map(|kind| match kind {
									native::InlayHintKind::PARAMETER => {
										Ok(inlay_hint::Kind::Parameter)
									},
									native::InlayHintKind::TYPE => Ok(inlay_hint::Kind::Type),
									_ => Err(tg::error!("unknown javascript inlay hint kind")),
								})
								.transpose()?;
							let label = hint.label.string.unwrap_or_else(|| {
								hint.label
									.inlay_hint_label_parts
									.unwrap_or_default()
									.into_iter()
									.map(|part| part.value)
									.collect()
							});
							let position = tg::Position {
								character: hint.position.character,
								line: hint.position.line,
							};
							let hint = inlay_hint::Hint {
								kind,
								label,
								padding_left: hint.padding_left,
								padding_right: hint.padding_right,
								position,
							};
							Ok::<_, tg::Error>(hint)
						})
						.collect()
				})
				.transpose()?;
			let output = inlay_hint::Output { hints };

			Ok(output)
		})
	}
}
