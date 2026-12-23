use tangram_client::prelude::*;

pub fn object_module(
	module: &tg::module::Data,
	ancestors: &[tg::object::Id],
) -> tg::Result<String> {
	let class = match module.kind {
		tg::module::Kind::Artifact => "Artifact",
		tg::module::Kind::Blob => "Blob",
		tg::module::Kind::Command => "Command",
		tg::module::Kind::Directory => "Directory",
		tg::module::Kind::Error => "Error",
		tg::module::Kind::File => "File",
		tg::module::Kind::Graph => "Graph",
		tg::module::Kind::Object => "Object",
		tg::module::Kind::Symlink => "Symlink",
		tg::module::Kind::InterfaceJson
		| tg::module::Kind::InterfacePython
		| tg::module::Kind::InterfaceTypeScript
		| tg::module::Kind::Json
		| tg::module::Kind::Toml
		| tg::module::Kind::Yaml
		| tg::module::Kind::TypeScriptDeclaration
		| tg::module::Kind::JavaScript
		| tg::module::Kind::Python
		| tg::module::Kind::TypeScript => return Err(tg::error!("expected an object module")),
	};
	let ancestors = serde_json::to_string(ancestors).unwrap();
	let mut prefix = String::new();
	let expression = match &module.referent.node {
		tg::module::data::Source::Edge(edge) => match edge {
			tg::graph::data::Edge::Index(_) => return Err(tg::error!("missing graph")),
			tg::graph::data::Edge::Object(id) => {
				let id = serde_json::to_string(&id.to_string()).unwrap();
				format!("tg.Object.with_id({id}, ancestors={ancestors})")
			},
			tg::graph::data::Edge::Pointer(pointer) => {
				let pointer = serde_json::to_string(&pointer.to_string()).unwrap();
				prefix = format!(
					"pointer = tg.Graph.Pointer.from_data_string({pointer})\npointer.graph = tg.Graph.with_id(pointer.graph.id, ancestors={ancestors})\n"
				);
				let class = if class == "Object" { "Artifact" } else { class };
				format!("tg.{class}.with_pointer(pointer)")
			},
		},
		tg::module::data::Source::Path(_) => "None".to_owned(),
	};
	// Python's Artifact is a factory namespace, rather than a base class.
	let annotation = if module.kind == tg::module::Kind::Artifact {
		"tg.Directory | tg.File | tg.Symlink".to_owned()
	} else {
		format!("tg.{class}")
	};
	let text = format!(
		"from typing import cast as _cast\n{prefix}default: {annotation} = _cast({annotation}, {expression})\n"
	);
	Ok(text)
}
