use {
	crate::Component,
	std::path::Path,
	tangram_client::prelude::*,
	tangram_http::{body::Boxed as BoxBody, request::Ext as _},
	tangram_server_core::Session,
};

impl Component {
	pub async fn resolve_module(
		&self,
		session: &Session,
		arg: tg::module::resolve::Arg,
	) -> tg::Result<tg::module::resolve::Output> {
		let tg::module::resolve::Arg { referrer, import } = arg;

		// Get the referent.
		let referent = match referrer {
			None => Self::resolve_module_without_referrer(session, &import)
				.map_err(|error| tg::error!(!error, "failed to resolve module without referrer"))?,
			Some(referrer) => match referrer.referent.node() {
				tg::module::data::Source::Edge(edge) => {
					let referrer = referrer.referent.clone().map(|_| edge);
					self.resolve_module_with_edge_referrer(session, &referrer, &import)
						.await
						.map_err(|error| {
							tg::error!(!error, "failed to resolve module with edge referrer")
						})?
				},
				tg::module::data::Source::Path(path) => {
					let referrer = referrer.referent.clone().map(|_| path.as_ref());
					self.resolve_module_with_path_referrer(session, &referrer, &import)
						.await
						.map_err(|error| {
							tg::error!(!error, "failed to resolve module with path referrer")
						})?
				},
			},
		};

		// If the kind is not known, then try to infer it from the path extension.
		let kind = if let Some(kind) = import.kind {
			Some(kind)
		} else if let Some(path) = referent.path() {
			tg::module::module_kind_for_path(path).ok()
		} else if let tg::module::data::Source::Path(path) = referent.node() {
			tg::module::module_kind_for_path(path).ok()
		} else {
			None
		};

		// If the kind is still not known, then infer it from the object's kind. If it is a file, use the module field.
		let kind = if let Some(kind) = kind {
			kind
		} else {
			match referent.node() {
				tg::module::data::Source::Edge(edge) => match edge.kind(None)? {
					tg::object::Kind::Blob => tg::module::Kind::Blob,
					tg::object::Kind::Directory => tg::module::Kind::Directory,
					tg::object::Kind::File => {
						let edge = tg::graph::Edge::<tg::Artifact>::try_from_data(edge.clone())?;
						let artifact = match edge {
							tg::graph::Edge::Index(_) => return Err(tg::error!("missing graph")),
							tg::graph::Edge::Object(artifact) => artifact,
							tg::graph::Edge::Pointer(pointer) => {
								let graph = &pointer.graph;
								graph.state().set_tokens(referent.options.tokens.clone());
								tg::Artifact::with_pointer(pointer)
							},
						};
						artifact.state().set_tokens(referent.options.tokens.clone());
						let file = artifact
							.clone()
							.try_unwrap_file()
							.ok()
							.ok_or_else(|| tg::error!("expected a file"))?;
						file.module_with_instance(session)
							.await?
							.unwrap_or(tg::module::Kind::File)
					},
					tg::object::Kind::Symlink => tg::module::Kind::Symlink,
					tg::object::Kind::Graph => tg::module::Kind::Graph,
					tg::object::Kind::Command => tg::module::Kind::Command,
					tg::object::Kind::Error => tg::module::Kind::Error,
				},

				tg::module::data::Source::Path(path) => {
					let metadata = tokio::task::spawn_blocking({
						let filesystem = session.filesystem()?;
						let path = path.clone();
						move || filesystem.symlink_metadata(&path)
					})
					.await
					.map_err(|error| tg::error!(!error, "the metadata task panicked"))?
					.map_err(|error| tg::error!(!error, "failed to get the metadata"))?;
					if metadata.is_dir() {
						tg::module::Kind::Directory
					} else if metadata.is_file() {
						tg::module::Kind::File
					} else if metadata.is_symlink() {
						tg::module::Kind::Symlink
					} else {
						return Err(tg::error!("expected a directory, file, or symlink"));
					}
				},
			}
		};

		// Create the module.
		let module = tg::module::Data { kind, referent };

		// Create the output.
		let output = tg::module::resolve::Output { module };

		Ok(output)
	}

	fn resolve_module_without_referrer(
		session: &Session,
		import: &tg::module::Import,
	) -> tg::Result<tg::Referent<tg::module::data::Source>> {
		let edge = reference_node_to_object_edge(import.reference.node())
			.ok_or_else(|| tg::error!("expected a fully specified import"))?;
		if import.reference.options().get.is_some() {
			return Err(tg::error!("expected a fully specified import"));
		}
		if import.reference.options().source.is_some() {
			return Err(tg::error!("expected a fully specified import"));
		}
		let source = tg::module::data::Source::Edge(edge);
		let reference_options = import.reference.options();
		let location = reference_options
			.location
			.as_ref()
			.map(|location| session.local_location(Some(location)))
			.transpose()?;
		let options = tg::referent::Options {
			id: reference_options.id.clone(),
			location,
			name: reference_options.name.clone(),
			path: reference_options.path.clone(),
			store: reference_options.store.clone(),
			tag: reference_options.tag.clone(),
			tokens: reference_options.tokens.clone(),
		};
		let referent = tg::Referent {
			node: source,
			options,
		};
		Ok(referent)
	}

	async fn resolve_module_with_edge_referrer(
		&self,
		session: &Session,
		referrer: &tg::Referent<&tg::graph::data::Edge<tg::object::Id>>,
		import: &tg::module::Import,
	) -> tg::Result<tg::Referent<tg::module::data::Source>> {
		// Create the referrer file and its authorization object.
		let edge = tg::graph::Edge::<tg::Artifact>::try_from_data(referrer.node.clone())?;
		let (artifact, authorization): (tg::Artifact, tg::Object) = match edge {
			tg::graph::Edge::Index(_) => return Err(tg::error!("missing graph")),
			tg::graph::Edge::Object(artifact) => {
				let authorization = artifact.clone().into();
				(artifact, authorization)
			},
			tg::graph::Edge::Pointer(pointer) => {
				let authorization = pointer.graph.clone().into();
				let artifact = tg::Artifact::with_pointer(pointer);
				(artifact, authorization)
			},
		};
		artifact
			.state()
			.inherit_location(referrer.options.location.as_ref());
		artifact.state().set_tokens(referrer.options.tokens.clone());
		authorization
			.state()
			.inherit_location(referrer.options.location.as_ref());
		authorization
			.state()
			.set_tokens(referrer.options.tokens.clone());
		let file =
			artifact.clone().try_unwrap_file().ok().ok_or_else(
				|| tg::error!(referrer = %referrer.node, "the referrer must be a file"),
			)?;

		// Get the dependency edge and the refreshed authorization token.
		let mut dependency = file
			.get_dependency_edge_with_instance(session, &import.reference)
			.await
			.map_err(|error| tg::error!(!error, "failed to get the dependency edge"))?;
		let authorization = authorization.to_referent();

		// Create and attach an exact token for the dependency edge.
		let edge = dependency
			.0
			.node
			.clone()
			.ok_or_else(|| tg::error!("dependency has no resolved node"))?;
		let resource = match &edge {
			tg::graph::Edge::Index(_) => return Err(tg::error!("missing graph")),
			tg::graph::Edge::Object(object) => object.id().into(),
			tg::graph::Edge::Pointer(pointer) => pointer.graph.id().into(),
		};
		if let Some(token) =
			Self::create_module_resolution_token(session, resource, &authorization).await?
		{
			dependency
				.0
				.options
				.tokens
				.insert_local_authorization(token);
		}
		let object = match edge {
			tg::graph::Edge::Index(_) => return Err(tg::error!("missing graph")),
			tg::graph::Edge::Object(object) => {
				object.state().inherit_tokens(&dependency.0.options.tokens);
				object
			},
			tg::graph::Edge::Pointer(pointer) => {
				let graph = &pointer.graph;
				graph.state().inherit_tokens(&dependency.0.options.tokens);
				let artifact = tg::Artifact::with_pointer(pointer);
				artifact
					.state()
					.inherit_tokens(&dependency.0.options.tokens);
				artifact.into()
			},
		};

		// Resolve the dependency edge to a module referent.
		let referent = match (import.kind, &object) {
			(
				None
				| Some(
					tg::module::Kind::Json
					| tg::module::Kind::Toml
					| tg::module::Kind::Yaml
					| tg::module::Kind::JavaScript
					| tg::module::Kind::Python
					| tg::module::Kind::TypeScript,
				),
				tg::Object::Directory(directory),
			) => {
				let path = tg::module::try_get_root_module_file_name_with_instance(
					session,
					tg::Either::Left(directory),
				)
				.await
				.map_err(|error| tg::error!(!error, "failed to get the root module file name"))?;
				if let Some(path) = path {
					let edge = directory
						.get_entry_edge_with_instance(session, path)
						.await
						.map_err(|error| tg::error!(!error, "failed to get the entry edge"))?;
					let edge: tg::graph::Edge<tg::Object> = match edge {
						tg::graph::Edge::Index(_) => return Err(tg::error!("missing graph")),
						tg::graph::Edge::Pointer(pointer) => {
							if pointer.kind != tg::artifact::Kind::File {
								return Err(tg::error!("expected a file"));
							}
							tg::graph::Edge::Pointer(pointer)
						},
						tg::graph::Edge::Object(artifact) => {
							let file = artifact
								.try_unwrap_file()
								.ok()
								.ok_or_else(|| tg::error!("expected a file"))?;
							tg::graph::Edge::Object(file.into())
						},
					};
					let path = dependency
						.0
						.path()
						.map_or_else(|| path.into(), |p| p.join(path));
					let options = tg::referent::Options {
						id: dependency.0.id().cloned(),
						location: dependency.0.location().cloned(),
						name: dependency.0.name().map(ToOwned::to_owned),
						path: Some(path),
						store: dependency.0.store().cloned(),
						tag: dependency.0.tag().cloned(),
						tokens: dependency.0.tokens().clone(),
					};
					tg::Referent {
						node: edge,
						options,
					}
				} else if import.kind.is_none() {
					let node = dependency
						.0
						.node
						.ok_or_else(|| tg::error!("expected a resolved node"))?;
					tg::Referent {
						node,
						options: dependency.0.options,
					}
				} else {
					return Err(tg::error!("expected a root module"));
				}
			},
			(
				None
				| Some(
					tg::module::Kind::Json
					| tg::module::Kind::Toml
					| tg::module::Kind::Yaml
					| tg::module::Kind::JavaScript
					| tg::module::Kind::Python
					| tg::module::Kind::TypeScript
					| tg::module::Kind::TypeScriptDeclaration
					| tg::module::Kind::InterfaceJson
					| tg::module::Kind::InterfacePython
					| tg::module::Kind::InterfaceTypeScript
					| tg::module::Kind::File,
				),
				tg::Object::File(_),
			)
			| (Some(tg::module::Kind::Object), _)
			| (Some(tg::module::Kind::Blob), tg::Object::Blob(_))
			| (Some(tg::module::Kind::Directory), tg::Object::Directory(_))
			| (Some(tg::module::Kind::Symlink), tg::Object::Symlink(_))
			| (Some(tg::module::Kind::Graph), tg::Object::Graph(_))
			| (Some(tg::module::Kind::Command), tg::Object::Command(_))
			| (Some(tg::module::Kind::Error), tg::Object::Error(_))
			| (
				Some(tg::module::Kind::Artifact),
				tg::Object::Directory(_) | tg::Object::File(_) | tg::Object::Symlink(_),
			) => {
				let node = dependency
					.0
					.node
					.ok_or_else(|| tg::error!("expected a resolved node"))?;
				tg::Referent {
					node,
					options: dependency.0.options,
				}
			},
			(
				None
				| Some(
					tg::module::Kind::Json
					| tg::module::Kind::Toml
					| tg::module::Kind::Yaml
					| tg::module::Kind::JavaScript
					| tg::module::Kind::Python
					| tg::module::Kind::TypeScript
					| tg::module::Kind::TypeScriptDeclaration
					| tg::module::Kind::InterfaceJson
					| tg::module::Kind::InterfacePython
					| tg::module::Kind::InterfaceTypeScript,
				),
				_,
			) => {
				return Err(tg::error!("expected a file"));
			},
			(Some(tg::module::Kind::Artifact), _) => {
				return Err(tg::error!("expected an artifact"));
			},
			(Some(tg::module::Kind::Blob), _) => {
				return Err(tg::error!("expected a blob"));
			},
			(Some(tg::module::Kind::Directory), _) => {
				return Err(tg::error!("expected a directory"));
			},
			(Some(tg::module::Kind::File), _) => {
				return Err(tg::error!("expected a file"));
			},
			(Some(tg::module::Kind::Symlink), _) => {
				return Err(tg::error!("expected a symlink"));
			},
			(Some(tg::module::Kind::Graph), _) => {
				return Err(tg::error!("expected a graph"));
			},
			(Some(tg::module::Kind::Command), _) => {
				return Err(tg::error!("expected a command"));
			},
			(Some(tg::module::Kind::Error), _) => {
				return Err(tg::error!("expected an error"));
			},
		};

		// Retain the dependency's authorization before replacing its handles with IDs.
		let mut referent = referent;
		for child in referent.node.children() {
			let options = child.to_referent().options;
			referent.options.tokens.inherit(&options.tokens);
		}

		// Create the output referent and attach its exact token.
		let mut referent = referent.map(|edge| tg::module::data::Source::Edge(edge.to_data()));
		referent.inherit(referrer);
		Self::add_token_to_resolved_module_referent(session, &mut referent, &authorization).await?;

		Ok(referent)
	}

	async fn add_token_to_resolved_module_referent(
		session: &Session,
		referent: &mut tg::Referent<tg::module::data::Source>,
		authorization: &tg::Referent<tg::object::Id>,
	) -> tg::Result<()> {
		let tg::module::data::Source::Edge(edge) = &referent.node else {
			return Ok(());
		};
		let resource: tg::Id = match edge {
			tg::graph::data::Edge::Index(_) => return Err(tg::error!("missing graph")),
			tg::graph::data::Edge::Object(object) => object.clone().into(),
			tg::graph::data::Edge::Pointer(pointer) => pointer.graph.clone().into(),
		};
		let token =
			Self::create_module_resolution_token(session, resource.clone(), authorization).await?;
		if let Some(token) = token {
			referent.options.tokens.insert_local_authorization(token);
		}
		referent.options.tokens.normalize(Some(&resource));

		Ok(())
	}

	async fn create_module_resolution_token(
		session: &Session,
		resource: tg::Id,
		authorization: &tg::Referent<tg::object::Id>,
	) -> tg::Result<Option<tg::authorization::Token>> {
		let authorization_resource: tg::Id = authorization.node.clone().into();
		let permission = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);
		// Derive access to the dependency from the referrer, preserving the original sync root.
		if resource != authorization_resource {
			let key = tangram_server_core::authorization::cache::Key {
				principal: session.context.principal.clone(),
				resource: authorization_resource.clone(),
			};
			let entries = session
				.server
				.authorization_cache
				.get(&key, session.server.clock.unix_timestamp())
				.await;
			for entry in entries {
				if !entry.permissions.contains(&permission) {
					continue;
				}
				let sync = entry.sync.map(|mut sync| {
					sync.root.get_or_insert_with(|| authorization.node.clone());
					sync
				});
				session
					.cache_permissions(
						resource.clone(),
						vec![permission],
						sync,
						Some(entry.expires_at),
					)
					.await;
			}
		}

		let Some(authorization_token) = authorization
			.tokens()
			.local_authorization()
			.iter()
			.filter(|token| {
				token.body.resource == authorization_resource
					&& token.body.authorizes(permission)
					&& session
						.server
						.components
						.authorization
						.verify_token(session, token)
			})
			.max_by_key(|token| (!token.body.has_subject(), token.body.expires_at))
		else {
			return Ok(None);
		};
		let token = if authorization_token.body.resource == resource {
			Some(authorization_token.clone())
		} else {
			// Preserve the subject and the original root when deriving a dependency token.
			let body = &authorization_token.body;
			let scope = body.subject.clone().zip(body.sync.clone());
			let root = scope.as_ref().map(|_| {
				body.root
					.clone()
					.unwrap_or_else(|| authorization.node.clone())
			});
			session
				.server
				.components
				.authorization
				.create_token_with_sync(
					session,
					resource,
					vec![permission],
					root,
					scope,
					body.expires_at,
				)?
		};

		Ok(token)
	}

	async fn resolve_module_with_path_referrer(
		&self,
		session: &Session,
		referrer: &tg::Referent<&Path>,
		import: &tg::module::Import,
	) -> tg::Result<tg::Referent<tg::module::data::Source>> {
		let path = import.reference.options().source.as_ref().or(import
			.reference
			.node()
			.try_unwrap_path_ref()
			.ok());
		if let Some(path) = path {
			let path = if let Some(get) = import.reference.options().get.as_ref() {
				path.join(get)
			} else {
				path.to_owned()
			};
			let filesystem = session.filesystem()?;
			let path = tokio::task::spawn_blocking({
				let filesystem = filesystem.clone();
				let path = referrer.node.parent().unwrap().join(path);
				move || filesystem.canonicalize_parent(&path)
			})
			.await
			.map_err(|error| tg::error!(!error, "the canonicalize task panicked"))?
			.map_err(|error| tg::error!(!error, "failed to canonicalize the path"))?;
			let metadata = tokio::task::spawn_blocking({
				let filesystem = filesystem.clone();
				let path = path.clone();
				move || filesystem.symlink_metadata(&path)
			})
			.await
			.map_err(|error| tg::error!(!error, "the metadata task panicked"))?
			.map_err(|error| tg::error!(!error, "failed to get the metadata"))?;
			if metadata.is_dir()
				&& matches!(
					import.kind,
					None | Some(
						tg::module::Kind::Json
							| tg::module::Kind::Toml
							| tg::module::Kind::Yaml
							| tg::module::Kind::JavaScript
							| tg::module::Kind::Python
							| tg::module::Kind::TypeScript
					)
				)
				&& let Some(root_module_name) = tokio::task::spawn_blocking({
					let filesystem = filesystem.clone();
					let path = path.clone();
					move || filesystem.try_get_root_module_file_name(&path)
				})
				.await
				.map_err(|error| tg::error!(!error, "the root module task panicked"))??
			{
				let path = path.join(root_module_name);
				let source = tg::module::data::Source::Path(path);
				let referent = tg::Referent::with_node(source);
				return Ok(referent);
			}
			let source = tg::module::data::Source::Path(path);
			let referent = tg::Referent::with_node(source);
			Ok(referent)
		} else if referrer
			.node()
			.file_name()
			.is_some_and(|name| name == "<repl>.tg.js")
		{
			self.resolve_module_with_repl_referrer(session, import)
				.await
		} else {
			// Check in the referrer and resolve against that exact artifact.
			let options = tg::checkin::Options {
				unsolved_dependencies: true,
				watch: Some(true),
				..Default::default()
			};
			let path = referrer.node().to_path_buf();
			let updates = Vec::new();
			let arg = tg::checkin::Arg {
				options,
				path,
				updates,
			};
			let output = tg::checkin::checkin_with_instance(session, arg)
				.await
				.map_err(|error| tg::error!(!error, "failed to check in the path"))?;

			// Another watch can contain an older version of the same path.
			let edge = tg::graph::data::Edge::Object(output.artifact.node.into());
			let mut referrer = referrer.clone().map(|_| &edge);
			referrer
				.options
				.tokens
				.inherit(&output.artifact.options.tokens);
			let referent = self
				.resolve_module_with_edge_referrer(session, &referrer, import)
				.await
				.map_err(|error| {
					tg::error!(!error, "failed to resolve module with edge referrer")
				})?;

			Ok(referent)
		}
	}

	async fn resolve_module_with_repl_referrer(
		&self,
		session: &Session,
		import: &tg::module::Import,
	) -> tg::Result<tg::Referent<tg::module::data::Source>> {
		let output = import
			.reference
			.get_with_instance(session)
			.await
			.map_err(|error| tg::error!(!error, "failed to get the reference"))?;
		let tg::Referent { node, options } = output;
		let object = match node {
			tg::get::Node::Id(id) => {
				let id = tg::object::Id::try_from(id)?;
				tg::Object::with_id(id)
			},
			tg::get::Node::Pointer(pointer) => {
				let graph = tg::Graph::with_id(pointer.graph.clone());
				tg::Artifact::with_pointer(tg::graph::Pointer {
					graph,
					index: pointer.index,
					kind: pointer.kind,
				})
				.into()
			},
		};
		object.state().set_tokens(options.tokens.clone());
		let edge = match &object {
			tg::Object::Blob(blob) => tg::graph::data::Edge::Object(blob.id().into()),
			tg::Object::Directory(directory) => {
				tg::graph::data::Edge::Object(directory.id().into())
			},
			tg::Object::File(file) => tg::graph::data::Edge::Object(file.id().into()),
			tg::Object::Symlink(symlink) => tg::graph::data::Edge::Object(symlink.id().into()),
			tg::Object::Graph(graph) => tg::graph::data::Edge::Object(graph.id().into()),
			tg::Object::Command(command) => tg::graph::data::Edge::Object(command.id().into()),
			tg::Object::Error(error) => tg::graph::data::Edge::Object(error.id().into()),
		};
		let referent = match (import.kind, &object) {
			(
				None
				| Some(
					tg::module::Kind::Json
					| tg::module::Kind::Toml
					| tg::module::Kind::Yaml
					| tg::module::Kind::JavaScript
					| tg::module::Kind::Python
					| tg::module::Kind::TypeScript,
				),
				tg::Object::Directory(directory),
			) => {
				let path = tg::module::try_get_root_module_file_name_with_instance(
					session,
					tg::Either::Left(directory),
				)
				.await
				.map_err(|error| tg::error!(!error, "failed to get the root module file name"))?;
				if let Some(path) = path {
					let edge = directory
						.get_entry_edge_with_instance(session, path)
						.await
						.map_err(|error| tg::error!(!error, "failed to get the entry edge"))?;
					let edge = match edge {
						tg::graph::Edge::Index(_) => return Err(tg::error!("missing graph")),
						tg::graph::Edge::Pointer(pointer) => {
							if pointer.kind != tg::artifact::Kind::File {
								return Err(tg::error!("expected a file"));
							}
							tg::graph::data::Edge::Pointer(tg::graph::data::Pointer {
								graph: pointer.graph.id(),
								index: pointer.index,
								kind: pointer.kind,
							})
						},
						tg::graph::Edge::Object(artifact) => {
							let file = artifact
								.try_unwrap_file()
								.ok()
								.ok_or_else(|| tg::error!("expected a file"))?;
							tg::graph::data::Edge::Object(file.id().into())
						},
					};
					let path = options
						.path
						.as_ref()
						.map_or_else(|| path.into(), |p| p.join(path));
					let options = tg::referent::Options {
						id: options.id.clone(),
						location: options.location.clone(),
						name: options.name.clone(),
						path: Some(path),
						store: options.store.clone(),
						tag: options.tag.clone(),
						tokens: options.tokens.clone(),
					};
					tg::Referent {
						node: tg::module::data::Source::Edge(edge),
						options,
					}
				} else if import.kind.is_none() {
					tg::Referent {
						node: tg::module::data::Source::Edge(edge),
						options,
					}
				} else {
					return Err(tg::error!("expected a root module"));
				}
			},
			(
				None
				| Some(
					tg::module::Kind::Json
					| tg::module::Kind::Toml
					| tg::module::Kind::Yaml
					| tg::module::Kind::JavaScript
					| tg::module::Kind::Python
					| tg::module::Kind::TypeScript
					| tg::module::Kind::TypeScriptDeclaration
					| tg::module::Kind::InterfaceJson
					| tg::module::Kind::InterfacePython
					| tg::module::Kind::InterfaceTypeScript
					| tg::module::Kind::File,
				),
				tg::Object::File(_),
			)
			| (Some(tg::module::Kind::Object), _)
			| (Some(tg::module::Kind::Blob), tg::Object::Blob(_))
			| (Some(tg::module::Kind::Directory), tg::Object::Directory(_))
			| (Some(tg::module::Kind::Symlink), tg::Object::Symlink(_))
			| (Some(tg::module::Kind::Graph), tg::Object::Graph(_))
			| (Some(tg::module::Kind::Command), tg::Object::Command(_))
			| (Some(tg::module::Kind::Error), tg::Object::Error(_))
			| (
				Some(tg::module::Kind::Artifact),
				tg::Object::Directory(_) | tg::Object::File(_) | tg::Object::Symlink(_),
			) => tg::Referent {
				node: tg::module::data::Source::Edge(edge),
				options,
			},
			(
				None
				| Some(
					tg::module::Kind::Json
					| tg::module::Kind::Toml
					| tg::module::Kind::Yaml
					| tg::module::Kind::JavaScript
					| tg::module::Kind::Python
					| tg::module::Kind::TypeScript
					| tg::module::Kind::TypeScriptDeclaration
					| tg::module::Kind::InterfaceJson
					| tg::module::Kind::InterfacePython
					| tg::module::Kind::InterfaceTypeScript,
				),
				_,
			) => {
				return Err(tg::error!("expected a file"));
			},
			(Some(tg::module::Kind::Artifact), _) => {
				return Err(tg::error!("expected an artifact"));
			},
			(Some(tg::module::Kind::Blob), _) => {
				return Err(tg::error!("expected a blob"));
			},
			(Some(tg::module::Kind::Directory), _) => {
				return Err(tg::error!("expected a directory"));
			},
			(Some(tg::module::Kind::File), _) => {
				return Err(tg::error!("expected a file"));
			},
			(Some(tg::module::Kind::Symlink), _) => {
				return Err(tg::error!("expected a symlink"));
			},
			(Some(tg::module::Kind::Graph), _) => {
				return Err(tg::error!("expected a graph"));
			},
			(Some(tg::module::Kind::Command), _) => {
				return Err(tg::error!("expected a command"));
			},
			(Some(tg::module::Kind::Error), _) => {
				return Err(tg::error!("expected an error"));
			},
		};
		Ok(referent)
	}

	pub(crate) async fn resolve_module_request(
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
		let arg: tg::module::resolve::Arg = request
			.json()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the request body"))?;

		// Resolve the module.
		let mut output = self
			.resolve_module(session, arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to resolve the module"))?;
		if !matches!(output.module.kind, tg::module::Kind::TypeScriptDeclaration)
			&& let tg::module::data::Source::Path(path) = &mut output.module.referent.node
		{
			*path = session.client_path(path)?;
		}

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

fn reference_node_to_object_edge(
	node: &tg::reference::Node,
) -> Option<tg::graph::data::Edge<tg::object::Id>> {
	match node {
		tg::reference::Node::Id(id) => tg::object::Id::try_from(id.clone())
			.ok()
			.map(tg::graph::data::Edge::Object),
		tg::reference::Node::Pointer(pointer) => {
			Some(tg::graph::data::Edge::Pointer(pointer.clone()))
		},
		tg::reference::Node::Path(_) | tg::reference::Node::Specifier(_) => None,
	}
}
