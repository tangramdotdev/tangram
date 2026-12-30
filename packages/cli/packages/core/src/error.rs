use {
	crate::{
		Cli,
		terminal::{eprint, eprintln},
	},
	crossterm::style::Stylize as _,
	std::{fmt::Write as _, path::Path},
	tangram_client::prelude::*,
	tokio::io::AsyncReadExt as _,
};

impl Cli {
	pub fn print_error_basic(error: tg::Error, internal: bool) {
		let mut stack = vec![tg::Named::with_node(error)];

		while let Some(named_error) = stack.pop() {
			let error_handle = &named_error.node;

			// Get the object from the handle.
			let Some(error) = error_handle
				.state()
				.object()
				.map(|object| object.unwrap_error())
			else {
				eprintln!("{} {}", "->".red(), Self::format_error_source(&named_error));
				continue;
			};

			// Print the message.
			let message = error.message.as_deref().unwrap_or("an error occurred");
			eprintln!("{} {}", "->".red(), message.replace('\n', "\n   "));

			// Print the values.
			for (key, value) in &error.values {
				eprintln!("   {key} = {value}");
			}

			// Print the location.
			if let Some(location) = &error.location {
				let mut location = location.clone();
				if let tg::error::File::Module(module) = &mut location.file {
					module.referent.options.inherit_name(&named_error.name);
				}
				Self::print_error_location_basic(&location, internal);
			}

			// Print the stack.
			if let Some(error_stack) = &error.stack {
				for loc in error_stack {
					let mut location = loc.clone();
					if let tg::error::File::Module(module) = &mut location.file {
						module.referent.options.inherit_name(&named_error.name);
					}
					Self::print_error_location_basic(&location, internal);
				}
			}

			// Print the diagnostics.
			if let Some(diagnostics) = &error.diagnostics {
				for diag in diagnostics {
					let mut diagnostic = diag.clone();
					if let Some(location) = &mut diagnostic.location {
						location
							.module
							.referent
							.options
							.inherit_name(&named_error.name);
					}
					let severity = match diagnostic.severity {
						tg::diagnostic::Severity::Error => "error",
						tg::diagnostic::Severity::Warning => "warning",
						tg::diagnostic::Severity::Info => "info",
						tg::diagnostic::Severity::Hint => "hint",
					};
					eprintln!("{} {}", severity, diagnostic.message);
					if let Some(location) = &diagnostic.location {
						Self::print_location_basic(&location.module, &location.range);
					}
				}
			}

			// Add the source to the stack.
			if let Some(source) = &error.source {
				let source_handle = match &source.node {
					tg::Either::Left(object) => tg::Error::with_object(object.as_ref().clone()),
					tg::Either::Right(handle) => (**handle).clone(),
				};
				let mut named_source = tg::Named::new(source_handle, source.name.clone());
				named_source.inherit(&named_error);
				stack.push(named_source);
			}
		}
	}

	fn format_error_source(source: &tg::Named<tg::Error>) -> String {
		let mut message = source.node.id().to_string();
		let name = &source.name;
		let mut labels = Vec::new();
		if let Some(custom) = &name.custom {
			labels.push(custom.clone());
		}
		let root = name
			.tag
			.as_ref()
			.map(ToString::to_string)
			.or_else(|| name.id.as_ref().map(ToString::to_string));
		match (root, &name.path) {
			(Some(root), Some(path)) => labels.push(format!("{root}:{}", path.display())),
			(Some(root), None) => labels.push(root),
			(None, Some(path)) => labels.push(path.display().to_string()),
			(None, None) => {},
		}
		if !labels.is_empty() {
			write!(message, " ({})", labels.join(", ")).unwrap();
		}

		message
	}

	fn print_error_location_basic(location: &tg::error::Location, internal: bool) {
		match &location.file {
			tg::error::File::Internal(path) => {
				if internal {
					eprintln!(
						"   internal:{}:{}:{}",
						path.display(),
						location.range.start.line + 1,
						location.range.start.character + 1
					);
				}
			},
			tg::error::File::Module(module) => {
				Self::print_location_basic(module, &location.range);
			},
		}
	}

	fn print_location_basic(module: &tg::Module, range: &tg::Range) {
		match &module.referent.node {
			tg::module::Source::Edge(_) => {
				let mut title = String::new();
				if let Some(tag) = module.referent.tag() {
					write!(title, "{tag}").unwrap();
					if let Some(path) = module.referent.path() {
						write!(title, ":{}", path.display()).unwrap();
					}
				} else if let Some(path) = module.referent.path() {
					if path.components().next().is_some_and(|component| {
						matches!(component, std::path::Component::Normal(_))
					}) {
						write!(title, "./").unwrap();
					}
					write!(title, "{}", path.display()).unwrap();
				} else {
					write!(title, "<unknown>").unwrap();
				}
				eprint!(
					"   {title}:{}:{}",
					range.start.line + 1,
					range.start.character + 1,
				);
				eprintln!();
			},

			tg::module::Source::Path(path) => {
				eprint!(
					"   {}:{}:{}",
					path.display(),
					range.start.line + 1,
					range.start.character + 1,
				);
			},
		}
	}

	pub async fn print_error(&mut self, error: tg::Error) {
		let internal = self
			.config
			.as_ref()
			.and_then(|config| config.error.as_ref())
			.and_then(|error| error.internal_locations)
			.unwrap_or(false);
		let mut stack = vec![tg::Named::with_node(error)];
		while let Some(named_error) = stack.pop() {
			// Attempt to get the object.
			let error = if let Some(error) = named_error
				.node
				.state()
				.object()
				.map(|object| object.unwrap_error())
			{
				error
			} else if let Some(error) = match self.client().await {
				Ok(client) => named_error.node.load_with_instance(&client).await.ok(),
				Err(_) => None,
			} {
				error
			} else {
				eprintln!("{} {}", "->".red(), Self::format_error_source(&named_error));
				continue;
			};

			// Print the message.
			let message = error.message.as_deref().unwrap_or("an error occurred");
			eprintln!("{} {}", "->".red(), message.replace('\n', "\n   "));

			// Print the values.
			for (key, value) in &error.values {
				eprintln!("   {} = {}", key, value);
			}

			// Print the location.
			if let Some(location) = &error.location {
				let mut location = location.clone();
				if let tg::error::File::Module(module) = &mut location.file {
					module.referent.options.inherit_name(&named_error.name);
				}
				self.print_error_location(&location, message, internal)
					.await;
			}

			// Print the stack.
			if let Some(error_stack) = &error.stack {
				for location in error_stack {
					let mut location = location.clone();
					if let tg::error::File::Module(module) = &mut location.file {
						module.referent.options.inherit_name(&named_error.name);
					}
					self.print_error_location(&location, message, internal)
						.await;
				}
			}

			// Print the diagnostics.
			if let Some(diagnostics) = &error.diagnostics {
				for diagnostic in diagnostics {
					let mut diagnostic = diagnostic.clone();
					if let Some(location) = &mut diagnostic.location {
						location
							.module
							.referent
							.options
							.inherit_name(&named_error.name);
					}
					self.print_diagnostic(diagnostic).await;
				}
			}

			// Add the source to the stack.
			if let Some(source) = &error.source {
				let source_handle = match &source.node {
					tg::Either::Left(obj) => tg::Error::with_object((**obj).clone()),
					tg::Either::Right(handle) => (**handle).clone(),
				};
				let mut named_source = tg::Named::new(source_handle, source.name.clone());
				named_source.inherit(&named_error);
				stack.push(named_source);
			}
		}
	}

	async fn print_error_location(
		&mut self,
		location: &tg::error::Location,
		message: &str,
		internal: bool,
	) {
		match &location.file {
			tg::error::File::Internal(path) => {
				if internal {
					eprintln!(
						"   internal:{}:{}:{}",
						path.display(),
						location.range.start.line + 1,
						location.range.start.character + 1
					);
				}
			},
			tg::error::File::Module(module) => {
				let location = tg::module::Location {
					module: module.clone(),
					range: location.range,
				};
				if let Some(string) = self.format_location(&location, message).await {
					eprintln!("{string}");
				}
			},
		}
	}

	pub async fn print_diagnostic(&mut self, diagnostic: tg::Diagnostic) {
		if self.args.verbosity.quiet()
			&& matches!(
				diagnostic.severity,
				tg::diagnostic::Severity::Hint | tg::diagnostic::Severity::Info
			) {
			return;
		}
		let message = self.format_diagnostic(diagnostic).await;
		eprintln!("{message}");
	}

	pub(crate) async fn format_diagnostic(&mut self, diagnostic: tg::Diagnostic) -> String {
		let severity = match diagnostic.severity {
			tg::diagnostic::Severity::Error => "error".red().bold(),
			tg::diagnostic::Severity::Warning => "warning".yellow().bold(),
			tg::diagnostic::Severity::Info => "info".blue().bold(),
			tg::diagnostic::Severity::Hint => "hint".cyan().bold(),
		};
		let mut message = format!("{severity} {}", diagnostic.message);
		if let Some(location) = &diagnostic.location
			&& let Some(code) = Box::pin(self.format_location(location, &diagnostic.message)).await
		{
			write!(message, "\n{code}").unwrap();
		}

		message
	}

	async fn format_location(
		&mut self,
		location: &tg::module::Location,
		message: &str,
	) -> Option<String> {
		let tg::module::Location { module, range } = location;
		match &module.referent.node {
			tg::module::Source::Edge(edge) => {
				let mut title = String::new();
				if let Some(tag) = module.referent.tag() {
					write!(title, "{tag}").unwrap();
					if let Some(path) = module.referent.path() {
						write!(title, ":{}", path.display()).unwrap();
					}
				} else if let Some(path) = module.referent.path() {
					if path.components().next().is_some_and(|component| {
						matches!(component, std::path::Component::Normal(_))
					}) {
						write!(title, "./").unwrap();
					}
					write!(title, "{}", path.display()).unwrap();
				} else {
					write!(title, "<unknown>").unwrap();
				}
				self.format_code_with_edge(&title, range, message, edge)
					.await
			},

			tg::module::Source::Path(path) => {
				Self::format_code_with_path(&path.display().to_string(), range, message, path).await
			},
		}
	}

	async fn format_code_with_edge(
		&mut self,
		title: &str,
		range: &tg::Range,
		message: &str,
		edge: &tg::graph::Edge<tg::Object>,
	) -> Option<String> {
		let client = self.client().await.ok()?;
		let file = match edge {
			tg::graph::Edge::Index(_) => return None,
			tg::graph::Edge::Object(object) => object.clone().try_unwrap_file().ok()?,
			tg::graph::Edge::Pointer(pointer) => pointer
				.get_with_instance(&client)
				.await
				.ok()?
				.try_unwrap_file()
				.ok()?,
		};
		let text = file.text_with_instance(&client).await.ok()?;
		Some(Self::format_code(title, range, message, text))
	}

	async fn format_code_with_path(
		title: &str,
		range: &tg::Range,
		message: &str,
		path: &Path,
	) -> Option<String> {
		let Ok(file) = tokio::fs::File::open(path).await else {
			return None;
		};
		let mut reader = tokio::io::BufReader::new(file);
		let mut buffer = Vec::new();
		reader.read_to_end(&mut buffer).await.ok();
		let Ok(text) = String::from_utf8(buffer) else {
			return None;
		};
		Some(Self::format_code(title, range, message, text))
	}

	fn format_code(title: &str, range: &tg::Range, message: &str, text: String) -> String {
		let range = range
			.try_to_byte_range_in_string(&text, tg::position::Encoding::Utf8)
			.unwrap_or(0..text.len());
		let label = miette::LabeledSpan::new_with_span(Some(message.to_owned()), range);
		let code = miette::NamedSource::new(title, text).with_language("JavaScript");
		let diagnostic = miette::diagnostic!(labels = vec![label], "hello world wow");
		let report = miette::Report::new(diagnostic).with_source_code(code);
		let mut string = String::new();
		write!(string, "{report:?}").unwrap();
		let (_, code) = string.split_once('\n').unwrap();
		code.trim_end().to_owned()
	}
}

#[cfg(test)]
mod tests {
	use {super::Cli, tangram_client::prelude::*};

	#[test]
	fn unloaded_error_names() {
		let id = tg::error::Id::new(b"unloaded");
		let mut error = tg::Named::with_node(tg::Error::with_id(id.clone()));
		assert_eq!(Cli::format_error_source(&error), id.to_string());
		error.name.custom = Some("compile".into());
		error.name.path = Some("src/main.ts".into());
		error.name.tag = Some("example".parse().unwrap());
		assert_eq!(
			Cli::format_error_source(&error),
			format!("{id} (compile, example:src/main.ts)")
		);
	}
}
