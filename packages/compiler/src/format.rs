use {super::Compiler, lsp_types as lsp, tangram_client::prelude::*};

impl Compiler {
	pub fn format(text: &str, kind: tg::module::Kind) -> tg::Result<String> {
		#[cfg(not(any(feature = "javascript", feature = "python")))]
		let _ = text;
		match kind {
			tg::module::Kind::Artifact
			| tg::module::Kind::Blob
			| tg::module::Kind::Command
			| tg::module::Kind::Directory
			| tg::module::Kind::Error
			| tg::module::Kind::File
			| tg::module::Kind::Graph
			| tg::module::Kind::Object
			| tg::module::Kind::Symlink => Err(tg::error!(%kind, "cannot format the module")),
			tg::module::Kind::InterfaceJson
			| tg::module::Kind::InterfacePython
			| tg::module::Kind::InterfaceTypeScript
			| tg::module::Kind::Json
			| tg::module::Kind::Toml
			| tg::module::Kind::Yaml => Ok(text.to_owned()),
			tg::module::Kind::TypeScriptDeclaration
			| tg::module::Kind::JavaScript
			| tg::module::Kind::TypeScript => {
				#[cfg(feature = "javascript")]
				{
					Self::format_javascript(text)
				}
				#[cfg(not(feature = "javascript"))]
				{
					Err(tg::error!("the javascript feature is not enabled"))
				}
			},
			tg::module::Kind::Python => {
				#[cfg(feature = "python")]
				{
					Self::format_python(text)
				}
				#[cfg(not(feature = "python"))]
				{
					Err(tg::error!("the python feature is not enabled"))
				}
			},
		}
	}

	#[cfg(feature = "javascript")]
	fn format_javascript(text: &str) -> tg::Result<String> {
		let allocator = oxc::allocator::Allocator::default();
		let source_type = oxc::span::SourceType::ts();
		let options = oxc_formatter::JsFormatOptions {
			indent_style: oxc_formatter_core::IndentStyle::Tab,
			line_width: 80.try_into().unwrap(),
			..Default::default()
		};
		let source = oxc_formatter::Source::from_str(text, source_type, &allocator);
		let formatted = oxc_formatter::format(source, options)
			.result
			.map_err(|error| tg::error!(!error, "failed to format the module"))?
			.print()
			.map_err(|error| tg::error!(source = error, "failed to print the formatted module"))?
			.into_code();
		Ok(formatted)
	}

	#[cfg(feature = "python")]
	fn format_python(text: &str) -> tg::Result<String> {
		let options = ruff_python_formatter::PyFormatOptions::default()
			.with_target_version(ruff_python_ast::PythonVersion::PY315);
		let formatted = ruff_python_formatter::format_module_source(text, options)
			.map_err(|error| tg::error!(!error, "failed to format the module"))?
			.into_code();
		Ok(formatted)
	}
}

impl Compiler {
	pub(super) async fn handle_format_request(
		&self,
		params: lsp::DocumentFormattingParams,
	) -> tg::Result<Option<Vec<lsp::TextEdit>>> {
		// Get the module.
		let module = self.module_for_lsp_uri(&params.text_document.uri).await?;

		// Load the module.
		let text = self.load_module(&module).await?;

		// Get the text range.
		let encoding = *self.position_encoding.read().unwrap();
		let range = tg::Range::try_from_byte_range_in_string(&text, 0..text.len(), encoding)
			.ok_or_else(|| tg::error!("failed to create range"))?;

		// Format the text.
		let formatted_text = Self::format(&text, module.kind)?;

		// Create the edit.
		let edit = lsp::TextEdit {
			range: range.into(),
			new_text: formatted_text,
		};

		Ok(Some(vec![edit]))
	}
}
