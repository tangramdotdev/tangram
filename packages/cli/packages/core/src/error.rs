use {
	crate::Cli,
	anstream::eprintln,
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
			.and_then(|config| config.advanced.as_ref())
			.and_then(|advanced| advanced.internal_error_locations)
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
				self.print_location(&location, message).await;
			},
		}
	}

	pub async fn print_diagnostic(&mut self, diagnostic: tg::Diagnostic) {
		if self.args.quiet.get()
			&& matches!(
				diagnostic.severity,
				tg::diagnostic::Severity::Hint | tg::diagnostic::Severity::Info
			) {
			return;
		}
		let severity = match diagnostic.severity {
			tg::diagnostic::Severity::Error => "error".red().bold(),
			tg::diagnostic::Severity::Warning => "warning".yellow().bold(),
			tg::diagnostic::Severity::Info => "info".blue().bold(),
			tg::diagnostic::Severity::Hint => "hint".cyan().bold(),
		};
		eprintln!("{severity} {}", diagnostic.message);
		if let Some(location) = &diagnostic.location {
			Box::pin(self.print_location(location, &diagnostic.message)).await;
		}
	}

	async fn print_location(&mut self, location: &tg::module::Location, message: &str) {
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
				if true {
					self.print_code_with_edge(&title, range, message, edge)
						.await;
				} else {
					eprintln!(
						"   {title}:{}:{}",
						location.range.start.line + 1,
						location.range.start.character + 1,
					);
				}
			},

			tg::module::Source::Path(path) => {
				if true {
					Self::print_code_with_path(&path.display().to_string(), range, message, path)
						.await;
				} else {
					eprintln!(
						"   {}:{}:{}",
						path.display(),
						location.range.start.line + 1,
						location.range.start.character + 1,
					);
				}
			},
		}
	}

	async fn print_code_with_edge(
		&mut self,
		title: &str,
		range: &tg::Range,
		message: &str,
		edge: &tg::graph::Edge<tg::Object>,
	) {
		let Ok(client) = self.client().await else {
			return;
		};
		let file = match edge {
			tg::graph::Edge::Index(_) => return,
			tg::graph::Edge::Pointer(pointer) => {
				let Ok(artifact) = pointer.get_with_instance(&client).await else {
					return;
				};
				let Ok(file) = artifact.try_unwrap_file() else {
					return;
				};
				file
			},
			tg::graph::Edge::Object(object) => {
				let Ok(file) = object.clone().try_unwrap_file() else {
					return;
				};
				file
			},
		};
		let Ok(text) = file.text_with_instance(&client).await else {
			return;
		};
		Self::print_code(title, range, message, text);
	}

	async fn print_code_with_path(title: &str, range: &tg::Range, message: &str, path: &Path) {
		let Ok(file) = tokio::fs::File::open(path).await else {
			return;
		};
		let mut reader = tokio::io::BufReader::new(file);
		let mut buffer = Vec::new();
		reader.read_to_end(&mut buffer).await.ok();
		let Ok(text) = String::from_utf8(buffer) else {
			return;
		};
		Self::print_code(title, range, message, text);
	}

	fn print_code(title: &str, range: &tg::Range, message: &str, text: String) {
		let range = range
			.try_to_byte_range_in_string(&text, tg::position::Encoding::Utf8)
			.unwrap_or(0..text.len());
		let label = miette::LabeledSpan::new_with_span(Some(message.to_owned()), range);
		let code = miette::NamedSource::new(title, text).with_language("JavaScript");
		let diagnostic = miette::diagnostic!(labels = vec![label], "hello world wow");
		let report = miette::Report::new(diagnostic).with_source_code(code);
		let mut string = String::new();
		write!(string, "{report:?}").unwrap();
		let string = &string[string.find('\n').unwrap() + 1..].trim_end();
		eprintln!("{string}");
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
