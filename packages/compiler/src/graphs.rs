use {
	std::{
		collections::HashMap,
		sync::{Arc, Mutex},
	},
	tangram_client::prelude::*,
};

#[cfg(test)]
mod tests;

/// The graphs that a runtime has loaded, so that resolving and loading the modules of a graph loads the graph once.
#[derive(Default)]
pub struct Graphs {
	pub ancestry: Ancestry,
	graphs: Mutex<HashMap<tg::graph::Id, tg::Graph, tg::id::BuildHasher>>,
}

/// The paths to objects reached during module resolution, separate from module identity.
#[derive(Default)]
pub struct Ancestry(Mutex<HashMap<tg::object::Id, Arc<tg::object::Ancestor>, tg::id::BuildHasher>>);

impl Ancestry {
	#[must_use]
	pub fn ancestors(&self, module: &tg::module::Data) -> Vec<tg::object::Id> {
		self.ancestor(&module.referent.node)
			.map_or_else(Vec::new, |ancestor| ancestor.ids())
	}

	/// Attach the known path when submitting a module to the server.
	#[must_use]
	pub fn with_ancestors(&self, mut module: tg::module::Data) -> tg::module::Data {
		if module.referent.options.ancestors.is_empty() {
			module.referent.options.ancestors = self.ancestors(&module);
		}
		module
	}

	/// Keep the resolved path out of compiler cache keys.
	pub fn remember(&self, module: &mut tg::module::Data) {
		let ancestors = std::mem::take(&mut module.referent.options.ancestors);
		self.insert(module, &ancestors);
	}

	pub fn insert(&self, module: &tg::module::Data, ancestors: &[tg::object::Id]) {
		if let Some(id) = Self::id(&module.referent.node)
			&& let Some(ancestor) = tg::object::Ancestor::from_ids(ancestors)
		{
			self.0.lock().unwrap().entry(id).or_insert(ancestor);
		}
	}

	pub fn remember_object(&self, object: &tg::Object) {
		if let Some(ancestor) = object.state().ancestor() {
			self.0
				.lock()
				.unwrap()
				.entry(object.id())
				.or_insert(ancestor);
		}
	}

	pub fn edge(
		&self,
		module: &tg::module::Data,
	) -> tg::Result<Option<tg::graph::Edge<tg::Object>>> {
		let tg::module::data::Source::Edge(edge) = &module.referent.node else {
			return Ok(None);
		};
		let ancestor = self.ancestor(&module.referent.node);
		let edge = tg::graph::Edge::try_from_data_with_ancestor(edge.clone(), ancestor)?;
		Ok(Some(edge))
	}

	#[must_use]
	pub fn ancestor(&self, source: &tg::module::data::Source) -> Option<Arc<tg::object::Ancestor>> {
		let id = Self::id(source)?;
		self.0.lock().unwrap().get(&id).cloned()
	}

	fn id(source: &tg::module::data::Source) -> Option<tg::object::Id> {
		match source {
			tg::module::data::Source::Edge(tg::graph::data::Edge::Object(id)) => Some(id.clone()),
			tg::module::data::Source::Edge(tg::graph::data::Edge::Pointer(pointer)) => {
				Some(pointer.graph.clone().into())
			},
			tg::module::data::Source::Edge(tg::graph::data::Edge::Index(_))
			| tg::module::data::Source::Path(_) => None,
		}
	}
}

impl Graphs {
	/// Resolve an import of a file in a graph to another file in the same graph without the instance, returning `None` when the instance must resolve it.
	pub async fn try_resolve_module<I>(
		&self,
		instance: &I,
		referrer: &tg::module::Data,
		import: &tg::module::Import,
	) -> Option<tg::module::Data>
	where
		I: tg::Instance,
	{
		self.try_resolve_module_inner(instance, referrer, import)
			.await
			.ok()
			.flatten()
	}

	async fn try_resolve_module_inner<I>(
		&self,
		instance: &I,
		referrer: &tg::module::Data,
		import: &tg::module::Import,
	) -> tg::Result<Option<tg::module::Data>>
	where
		I: tg::Instance,
	{
		// Only resolve imports of modules or files.
		if !matches!(
			import.kind,
			None | Some(
				tg::module::Kind::JavaScript
					| tg::module::Kind::Python
					| tg::module::Kind::TypeScript
					| tg::module::Kind::TypeScriptDeclaration
					| tg::module::Kind::File
			)
		) {
			return Ok(None);
		}

		// Get the referrer's file.
		let Some((graph, file)) = self.try_get_file(&referrer.referent) else {
			return Ok(None);
		};

		// Get the dependency, which must be a file in the same graph.
		let dependency = file
			.get_dependency_edge_with_instance(instance, &import.reference)
			.await?;
		let Some(edge) = dependency.0.node else {
			return Ok(None);
		};
		let tg::graph::Edge::Pointer(pointer) = &edge else {
			return Ok(None);
		};
		let pointer = pointer.clone();
		if pointer.kind != tg::artifact::Kind::File || pointer.graph.id() != graph.id() {
			return Ok(None);
		}

		let mut referent = tg::Referent {
			node: tg::module::data::Source::Edge(edge.to_data()),
			options: dependency.0.options,
		};
		referent.inherit(&referrer.referent);

		// Get the kind from the import, the path's extension, or the file's module field.
		let kind = if let Some(kind) = import.kind {
			kind
		} else if let Some(kind) = referent
			.path()
			.and_then(|path| tg::module::module_kind_for_path(path).ok())
		{
			kind
		} else {
			let file = tg::Artifact::with_pointer(pointer)
				.try_unwrap_file()
				.ok()
				.ok_or_else(|| tg::error!("expected a file"))?;
			file.module_with_instance(instance)
				.await?
				.unwrap_or(tg::module::Kind::File)
		};

		// Create the module.
		let module = tg::module::Data { kind, referent };

		Ok(Some(module))
	}

	/// Load a module that is a file in a graph and is written in the language without the instance, returning `None` when the instance must load it.
	pub async fn try_load_module<I>(
		&self,
		instance: &I,
		module: &tg::module::Data,
		language: tg::module::load::Language,
	) -> Option<tg::module::load::Output>
	where
		I: tg::Instance,
	{
		self.try_load_module_inner(instance, module, language)
			.await
			.ok()
			.flatten()
	}

	async fn try_load_module_inner<I>(
		&self,
		instance: &I,
		module: &tg::module::Data,
		language: tg::module::load::Language,
	) -> tg::Result<Option<tg::module::load::Output>>
	where
		I: tg::Instance,
	{
		// Only load modules written in the language.
		if !matches!(
			(language, module.kind),
			(
				tg::module::load::Language::JavaScript,
				tg::module::Kind::JavaScript | tg::module::Kind::TypeScript
			) | (tg::module::load::Language::Python, tg::module::Kind::Python)
		) {
			return Ok(None);
		}

		// Get the module's file.
		let Some((_, file)) = self.try_get_file(&module.referent) else {
			return Ok(None);
		};

		// Read the file's contents.
		let contents = file.contents_with_instance(instance).await?;
		let text = contents.text_with_instance(instance).await?;

		// Prepare the text as the server does.
		let text = crate::load::module(module, &text, Some(language))?;

		// Create the output.
		let output = tg::module::load::Output { text };

		Ok(Some(output))
	}

	/// Get the file that a local referent points to in a graph, using the loaded graph if there is one.
	pub fn try_get_file(
		&self,
		referent: &tg::Referent<tg::module::data::Source>,
	) -> Option<(tg::Graph, tg::File)> {
		// Get the pointer.
		let tg::module::data::Source::Edge(tg::graph::data::Edge::Pointer(pointer)) =
			&referent.node
		else {
			return None;
		};
		if pointer.kind != tg::artifact::Kind::File
			|| !referent
				.options
				.location
				.as_ref()
				.is_none_or(tg::Location::is_local)
		{
			return None;
		}

		// Get or insert the graph.
		let graph = self
			.graphs
			.lock()
			.unwrap()
			.entry(pointer.graph.clone())
			.or_insert_with(|| {
				let ancestor = self.ancestry.ancestor(&referent.node);
				let state =
					tg::object::State::with_id_and_ancestor(pointer.graph.clone(), ancestor);
				tg::Graph::with_state(state)
			})
			.clone();

		// Create the file.
		let pointer = tg::graph::Pointer {
			graph: graph.clone(),
			index: pointer.index,
			kind: pointer.kind,
		};
		let file = tg::Artifact::with_pointer(pointer).try_unwrap_file().ok()?;

		Some((graph, file))
	}
}
