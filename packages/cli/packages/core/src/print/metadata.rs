use {
	super::{Cell, Row, Table},
	tangram_client::prelude::*,
};

#[derive(deser::Serialize)]
pub struct Entry {
	#[deser(flatten)]
	data: tg::object::metadata::Subtree,

	#[deser(skip_serializing_if = Option::is_none)]
	objects: Option<&'static str>,

	scope: &'static str,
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
			objects: None,
			scope: "Node",
		},
		Entry {
			data: data.subtree.clone(),
			objects: None,
			scope: "Subtree",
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
		objects: Some("Processes"),
		scope: "Subtree",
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
				objects: Some(name),
				scope,
			};
			rows.push(entry);
		}
	}
	rows
}

#[must_use]
pub fn table(entries: &[Entry]) -> Table {
	let mut table = if entries.first().is_some_and(|entry| entry.objects.is_some()) {
		Table::new([
			"Scope", "Objects", "Count", "Depth", "Size", "Solvable", "Solved",
		])
	} else {
		Table::new(["Scope", "Count", "Depth", "Size", "Solvable", "Solved"])
	};
	for entry in entries {
		let mut cells = vec![Cell::text(entry.scope)];
		if let Some(objects) = entry.objects {
			cells.push(Cell::text(objects));
		}
		let data = &entry.data;
		cells.extend([
			data.count.map_or_else(Cell::empty, Cell::number),
			data.depth.map_or_else(Cell::empty, Cell::number),
			data.size
				.map(tg::bytes::format)
				.map_or_else(Cell::empty, Cell::number),
			data.solvable.map_or_else(Cell::empty, Cell::boolean),
			data.solved.map_or_else(Cell::empty, Cell::boolean),
		]);
		table.push(Row(cells));
	}
	table.sort();
	table
}
