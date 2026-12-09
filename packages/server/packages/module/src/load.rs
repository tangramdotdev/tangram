use {
	crate::Component,
	indoc::formatdoc,
	tangram_client::prelude::*,
	tangram_http::{body::Boxed as BoxBody, request::Ext as _},
	tangram_server_core::Session,
	tokio::io::AsyncReadExt as _,
};

impl Component {
	pub async fn load_module(
		&self,
		session: &Session,
		arg: tg::module::load::Arg,
	) -> tg::Result<tg::module::load::Output> {
		if arg.module.kind != tg::module::Kind::TypeScriptDeclaration
			&& matches!(arg.module.referent.node, tg::module::data::Source::Path(_))
			&& !matches!(session.context.principal, tg::Principal::Root)
		{
			return Err(tg::error!("unauthorized"));
		}

		#[cfg(not(feature = "python"))]
		if arg.module.kind == tg::module::Kind::Python
			|| arg.language == Some(tg::module::load::Language::Python)
		{
			return Err(tg::error!("the python feature is not enabled"));
		}

		#[cfg(not(feature = "javascript"))]
		if matches!(
			arg.module.kind,
			tg::module::Kind::JavaScript
				| tg::module::Kind::TypeScript
				| tg::module::Kind::TypeScriptDeclaration
		) || arg.language == Some(tg::module::load::Language::JavaScript)
		{
			return Err(tg::error!("the javascript feature is not enabled"));
		}

		// Generate the Python representation of object modules.
		#[cfg(feature = "python")]
		if arg.language == Some(tg::module::load::Language::Python)
			&& !matches!(
				arg.module.kind,
				tg::module::Kind::Json
					| tg::module::Kind::Toml
					| tg::module::Kind::Yaml
					| tg::module::Kind::JavaScript
					| tg::module::Kind::TypeScript
					| tg::module::Kind::TypeScriptDeclaration
					| tg::module::Kind::Python
			) {
			let text = tangram_compiler::python::load::object_module(&arg.module)?;
			return Ok(tg::module::load::Output {
				text,
				tokens: tg::authorization::Tokens::default(),
			});
		}

		// Generate the bindings of a config module from its interface file, without resolving the interface's imports, which the bindings use only for types.
		#[cfg(all(feature = "javascript", feature = "python"))]
		if arg.module.kind.is_config()
			&& let Some(language) = arg.language
		{
			let mut output = self.load_module_inner(session, &arg.module).await?;
			let filesystem = session.compiler_filesystem();
			let module = tangram_compiler::config::try_get_interface_module(
				session,
				&*filesystem,
				&arg.module,
				&output.text,
			)
			.await?;
			let (interface, text) = if let Some(module) = module {
				let text = self.load_module_inner(session, &module).await?.text;
				let language = tg::interface::Language::for_kind(module.kind)
					.ok_or_else(|| tg::error!("expected an interface module"))?;
				let interface = tg::interface::parse::parse(&text, language)?;
				tangram_compiler::config::check_interface(&interface)?;
				(interface, text)
			} else {
				(tg::Interface::default(), output.text.clone())
			};
			output.text = tangram_compiler::load::bindings(&interface, &text, language);
			return Ok(output);
		}

		let mut output = self.load_module_inner(session, &arg.module).await?;
		output.text = tangram_compiler::load::module(&arg.module, &output.text, arg.language)?;
		Ok(output)
	}

	pub(crate) async fn load_module_inner(
		&self,
		session: &Session,
		module: &tg::module::Data,
	) -> tg::Result<tg::module::load::Output> {
		match module {
			// Handle a declaration.
			tg::module::Data {
				kind: tg::module::Kind::TypeScriptDeclaration,
				referent:
					tg::Referent {
						node: tg::module::data::Source::Path(path),
						..
					},
			} => {
				let file = tangram_compiler::LIBRARY
					.get_file(path)
					.ok_or_else(|| tg::error!(?path, "failed to find the library module"))?;
				let text = file.contents_utf8().unwrap().to_owned();
				Ok(tg::module::load::Output {
					text,
					tokens: tg::authorization::Tokens::default(),
				})
			},

			// Handle a text module from a path.
			tg::module::Data {
				kind:
					tg::module::Kind::InterfaceJson
					| tg::module::Kind::InterfacePython
					| tg::module::Kind::InterfaceTypeScript
					| tg::module::Kind::Json
					| tg::module::Kind::Toml
					| tg::module::Kind::Yaml
					| tg::module::Kind::JavaScript
					| tg::module::Kind::TypeScript
					| tg::module::Kind::Python,
				referent:
					tg::Referent {
						node: tg::module::data::Source::Path(path),
						..
					},
				..
			} => {
				// Otherwise, load from the path as the caller.
				let bytes = tokio::task::spawn_blocking({
					let filesystem = session.filesystem()?;
					let path = path.clone();
					move || filesystem.read(&path)
				})
				.await
				.map_err(|error| tg::error!(!error, "the read task panicked"))?
				.map_err(|error| tg::error!(!error, "failed to read the file"))?;
				let text = String::from_utf8(bytes).map_err(
					|error| tg::error!(!error, path = %path.display(), "failed to read the file"),
				)?;
				Ok(tg::module::load::Output {
					text,
					tokens: tg::authorization::Tokens::default(),
				})
			},

			// Handle a text module from an object.
			tg::module::Data {
				kind:
					tg::module::Kind::InterfaceJson
					| tg::module::Kind::InterfacePython
					| tg::module::Kind::InterfaceTypeScript
					| tg::module::Kind::Json
					| tg::module::Kind::Toml
					| tg::module::Kind::Yaml
					| tg::module::Kind::JavaScript
					| tg::module::Kind::TypeScript
					| tg::module::Kind::Python,
				referent:
					tg::Referent {
						node: tg::module::data::Source::Edge(edge),
						options,
					},
				..
			} => {
				let (graph, resource, object) = match edge {
					tg::graph::data::Edge::Index(_) => return Err(tg::error!("expected a file")),
					tg::graph::data::Edge::Object(object) => {
						let resource = tg::Id::from(object.clone());
						(None, resource, tg::Object::with_id(object.clone()))
					},
					tg::graph::data::Edge::Pointer(pointer) => {
						let pointer = tg::graph::Pointer::try_from_data(pointer.clone())?;
						let graph = pointer.graph.clone();
						let resource = tg::Id::from(graph.id());
						graph.state().set_tokens(options.tokens.clone());
						graph.state().inherit_location(options.location.as_ref());
						(
							Some(graph),
							resource,
							tg::Artifact::with_pointer(pointer).into(),
						)
					},
				};
				object.state().inherit_location(options.location.as_ref());
				object.state().set_tokens(options.tokens.clone());
				let file = object
					.try_unwrap_file()
					.ok()
					.ok_or_else(|| tg::error!("expected a file"))?;
				let contents = file
					.contents_with_instance(session)
					.await
					.map_err(|error| tg::error!(!error, "failed to get the file contents"))?;
				// Retain the contents authorization even when the reader can use a checkout.
				contents
					.load_with_instance(session)
					.await
					.map_err(|error| tg::error!(!error, "failed to load the module contents"))?;
				let mut reader = session
					.server
					.components
					.read
					.reader(session, contents)
					.await
					.map_err(|error| tg::error!(!error, "failed to create the module reader"))?;
				let mut text = String::new();
				reader
					.read_to_string(&mut text)
					.await
					.map_err(|error| tg::error!(!error, "failed to read the module text"))?;
				let mut tokens = file.to_referent().options.tokens;
				if let Some(graph) = &graph {
					tokens.inherit_with_resource(&graph.state().tokens(), Some(&resource));
				} else {
					tokens.normalize(Some(&resource));
				}
				Ok(tg::module::load::Output { text, tokens })
			},

			// Handle object modules.
			tg::module::Data {
				kind:
					tg::module::Kind::Object
					| tg::module::Kind::Blob
					| tg::module::Kind::Artifact
					| tg::module::Kind::Directory
					| tg::module::Kind::File
					| tg::module::Kind::Symlink
					| tg::module::Kind::Graph
					| tg::module::Kind::Command,
				referent: tg::Referent {
					node: source,
					options,
				},
				..
			} => {
				let class = match module.kind {
					tg::module::Kind::Object => "Object",
					tg::module::Kind::Blob => "Blob",
					tg::module::Kind::Artifact => "Artifact",
					tg::module::Kind::Directory => "Directory",
					tg::module::Kind::File => "File",
					tg::module::Kind::Symlink => "Symlink",
					tg::module::Kind::Graph => "Graph",
					tg::module::Kind::Command => "Command",
					_ => unreachable!(),
				};
				let inherit_tokens = if options.tokens.is_empty() {
					String::new()
				} else {
					let tokens = serde_json::to_string(&options.tokens).unwrap();
					format!("tg.Object.inheritTokens(object, {tokens});")
				};
				let text = match source {
					tg::module::data::Source::Edge(edge) => match edge {
						tg::graph::data::Edge::Index(_) => return Err(tg::error!("missing graph")),
						tg::graph::data::Edge::Pointer(pointer) => {
							formatdoc!(
								r#"
										// @ts-nocheck
										const pointer = tg.Graph.Pointer.fromDataString("{pointer}");
										const object = tg.{class}.withPointer(pointer);
										{inherit_tokens}
										if (pointer.graph) {{
											tg.Object.inheritTokens(pointer.graph, object.state.tokens);
										}}
										export default object as tg.{class};
									"#
							)
						},
						tg::graph::data::Edge::Object(object) => {
							formatdoc!(
								r#"
										// @ts-nocheck
										const object = tg.{class}.withId("{object}");
										{inherit_tokens}
										export default object as tg.{class};
									"#
							)
						},
					},
					tg::module::data::Source::Path(_) => {
						formatdoc!(
							r"
								// @ts-nocheck
								export default undefined as tg.{class};
							"
						)
					},
				};
				Ok(tg::module::load::Output {
					text,
					tokens: tg::authorization::Tokens::default(),
				})
			},

			_ => Err(tg::error!("invalid module")),
		}
	}

	pub(crate) async fn load_module_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
	) -> tg::Result<http::Response<BoxBody>> {
		// Get the accept header.
		let accept = request
			.parse_header::<mime::Mime, _>(http::header::ACCEPT)
			.transpose()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the accept header"))?;

		// Get the arg.
		let arg: tg::module::load::Arg = request
			.json()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the request body"))?;

		// Load the module.
		let output = self
			.load_module(session, arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to load the module"))?;

		// Create the response.
		let (content_type, body) = match accept
			.as_ref()
			.map(|accept| (accept.type_(), accept.subtype()))
		{
			None | Some((mime::STAR, mime::STAR) | (mime::APPLICATION, mime::JSON)) => {
				let content_type = mime::APPLICATION_JSON;
				let body = serde_json::to_vec(&output).unwrap();
				(Some(content_type), BoxBody::with_bytes(body))
			},
			Some((type_, subtype)) => {
				return Err(tg::error!(argument, %type_, %subtype, "invalid accept type"));
			},
		};

		let mut response = http::Response::builder();
		if let Some(content_type) = content_type {
			response = response.header(http::header::CONTENT_TYPE, content_type.to_string());
		}
		let response = response.body(body).unwrap();
		Ok(response)
	}
}
