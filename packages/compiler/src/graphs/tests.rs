use {super::Graphs, tangram_client::prelude::*};

#[test]
fn module_ancestors_survive_graph_reconstruction() {
	let graph = tg::graph::Id::new(b"graph");
	let pointer = tg::graph::data::Pointer {
		graph: graph.clone(),
		index: 0,
		kind: tg::artifact::Kind::File,
	};
	let source = tg::module::data::Source::Edge(tg::graph::data::Edge::Pointer(pointer));
	let module = tg::module::Data {
		kind: tg::module::Kind::TypeScript,
		referent: tg::Referent::with_node(source),
	};
	let ancestors = vec![
		tg::directory::Id::new(b"root").into(),
		tg::file::Id::new(b"file").into(),
	];
	let mut output = tg::module::resolve::Output {
		module: module.clone(),
	};
	output
		.module
		.referent
		.options
		.ancestors
		.clone_from(&ancestors);
	let graphs = Graphs::default();
	graphs.ancestry.remember(&mut output.module);
	assert_eq!(output.module, module);
	assert_eq!(
		graphs
			.ancestry
			.with_ancestors(output.module)
			.referent
			.options
			.ancestors,
		ancestors
	);
	let (handle, _) = graphs.try_get_file(&module.referent).unwrap();
	assert_eq!(handle.id(), graph);
	assert_eq!(handle.state().ancestors(), ancestors);
	assert_eq!(graphs.ancestry.ancestors(&module), ancestors);
	assert_eq!(
		Graphs::default().ancestry.ancestors(&module),
		Vec::<tg::object::Id>::new()
	);
}
