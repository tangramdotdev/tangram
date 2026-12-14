use {
	super::{Cell, Row, Table},
	tangram_client::prelude::*,
};

#[must_use]
pub fn object(data: &tg::object::Metadata) -> Table {
	let mut table = Table::new(["Scope", "Count", "Depth", "Size", "Solvable", "Solved"]);
	let node = &data.node;
	let subtree = &data.subtree;
	table.push(Row::new([
		Cell::text("Node"),
		Cell::empty(),
		Cell::empty(),
		Cell::number(node.size),
		Cell::boolean(node.solvable),
		Cell::boolean(node.solved),
	]));
	table.push(Row::new([
		Cell::text("Subtree"),
		subtree.count.map_or_else(Cell::empty, Cell::number),
		subtree.depth.map_or_else(Cell::empty, Cell::number),
		subtree.size.map_or_else(Cell::empty, Cell::number),
		subtree.solvable.map_or_else(Cell::empty, Cell::boolean),
		subtree.solved.map_or_else(Cell::empty, Cell::boolean),
	]));
	table
}

#[must_use]
pub fn process(data: &tg::process::Metadata) -> Table {
	let mut table = Table::new([
		"Scope", "Objects", "Count", "Depth", "Size", "Solvable", "Solved",
	]);
	table.push(Row::new([
		Cell::text("Subtree"),
		Cell::text("Processes"),
		data.subtree.count.map_or_else(Cell::empty, Cell::number),
		data.subtree.depth.map_or_else(Cell::empty, Cell::number),
		Cell::empty(),
		Cell::empty(),
		Cell::empty(),
	]));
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
			table.push(Row::new([
				Cell::text(scope),
				Cell::text(name),
				objects.count.map_or_else(Cell::empty, Cell::number),
				objects.depth.map_or_else(Cell::empty, Cell::number),
				objects.size.map_or_else(Cell::empty, Cell::number),
				objects.solvable.map_or_else(Cell::empty, Cell::boolean),
				objects.solved.map_or_else(Cell::empty, Cell::boolean),
			]));
		}
	}
	table
}
