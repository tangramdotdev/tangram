use {
	super::{Cell, Table},
	tangram_client::prelude::*,
};

crate::columns!(count, depth, size, solvable, solved; row_header: Some("scope"));

#[derive(deser::Serialize)]
pub struct Entry {
	#[deser(flatten)]
	data: tg::object::metadata::Subtree,

	scope: String,
}

#[must_use]
pub fn object(data: &tg::object::Metadata) -> Table {
	table(&object_rows(data))
}

#[must_use]
pub fn object_rows(data: &tg::object::Metadata) -> [Entry; 2] {
	let node = tg::object::metadata::Subtree {
		count: None,
		depth: None,
		size: Some(data.node.size),
		solvable: Some(data.node.solvable),
		solved: Some(data.node.solved),
	};
	[
		Entry {
			data: node,
			scope: "Node".into(),
		},
		Entry {
			data: data.subtree.clone(),
			scope: "Subtree".into(),
		},
	]
}

#[must_use]
pub fn process(data: &tg::process::Metadata) -> Table {
	table(&process_rows(data))
}

#[must_use]
pub fn process_rows(data: &tg::process::Metadata) -> Vec<Entry> {
	let processes = tg::object::metadata::Subtree {
		count: data.subtree.count,
		depth: data.subtree.depth,
		..Default::default()
	};
	let mut rows = vec![Entry {
		data: processes,
		scope: "Process Subtree".into(),
	}];
	for (name, node, subtree) in [
		(
			"Command",
			&data.node.command_objects,
			&data.subtree.command_objects,
		),
		(
			"Error",
			&data.node.error_objects,
			&data.subtree.error_objects,
		),
		("Log", &data.node.log_objects, &data.subtree.log_objects),
		(
			"Output",
			&data.node.output_objects,
			&data.subtree.output_objects,
		),
	] {
		for (scope, objects) in [("Node", node), ("Subtree", subtree)] {
			let entry = Entry {
				data: objects.clone(),
				scope: format!("{name} {scope}"),
			};
			rows.push(entry);
		}
	}
	rows
}

#[must_use]
pub fn table(entries: &[Entry]) -> Table {
	let rows = entries.iter().map(|entry| {
		let data = &entry.data;
		let cells = [
			data.count.map_or_else(Cell::empty, Cell::number),
			data.depth.map_or_else(Cell::empty, Cell::number),
			data.size
				.map(tg::bytes::format)
				.map_or_else(Cell::empty, Cell::number),
			data.solvable.map_or_else(Cell::empty, Cell::boolean),
			data.solved.map_or_else(Cell::empty, Cell::boolean),
		];
		(&entry.scope, cells)
	});
	Table::with_row_headers(["Count", "Depth", "Size", "Solvable", "Solved"], rows)
}
