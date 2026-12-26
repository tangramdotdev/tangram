use {
	crate::prelude::*,
	bytes::Bytes,
	std::fmt::{Display, Result},
};

#[cfg(test)]
mod tests;

pub struct Printer<W> {
	depth: u64,
	first: bool,
	indent: usize,
	options: Options,
	set_color: fn(&mut W, Option<Color>) -> Result,
	writer: W,
}

#[derive(Clone, Debug, Default)]
pub struct Options {
	pub blobs: bool,
	pub color: bool,
	pub depth: Option<u64>,
	pub indent: usize,
	pub indentation: Option<&'static str>,
}

#[derive(Clone, Copy)]
pub enum Color {
	Blue,
	Gray,
	Green,
	Yellow,
}

impl Color {
	fn code(self) -> &'static str {
		match self {
			Self::Gray => "\x1b[38;5;244m",
			Self::Yellow => "\x1b[93m",
			Self::Green => "\x1b[32m",
			Self::Blue => "\x1b[94m",
		}
	}
}

impl<W> Printer<W>
where
	W: std::fmt::Write,
{
	const RESET: &'static str = "\x1b[0m";

	pub fn new(writer: W, options: Options) -> Self {
		let indent = options.indent;
		Self {
			depth: 0,
			first: true,
			indent,
			options,
			set_color: |writer, color| writer.write_str(color.map_or(Self::RESET, Color::code)),
			writer,
		}
	}

	/// Send color changes to the writer instead of emitting ANSI escape sequences.
	#[must_use]
	pub fn with_color_writer(mut self, set_color: fn(&mut W, Option<Color>) -> Result) -> Self {
		self.set_color = set_color;
		self
	}

	fn with_color(&mut self, color: Color, f: impl FnOnce(&mut Self) -> Result) -> Result {
		if self.options.color {
			(self.set_color)(&mut self.writer, Some(color))?;
			f(self)?;
			(self.set_color)(&mut self.writer, None)?;
		} else {
			f(self)?;
		}
		Ok(())
	}

	fn color(&mut self, value: impl Display, color: Color) -> Result {
		self.with_color(color, |s| write!(s.writer, "{value}"))
	}

	fn call_start(&mut self, name: &str) -> Result {
		write!(self.writer, "tg.")?;
		self.color(name, Color::Blue)?;
		write!(self.writer, "(")
	}

	fn call_finish(&mut self) -> Result {
		write!(self.writer, ")")
	}

	fn indent(&mut self) -> Result {
		if let Some(indentation) = self.options.indentation {
			for _ in 0..self.indent {
				write!(self.writer, "{indentation}")?;
			}
		}
		Ok(())
	}

	fn start_map(&mut self) -> Result {
		self.first = true;
		write!(self.writer, "{{")?;
		self.indent += 1;
		Ok(())
	}

	fn map_entry(&mut self, key: &str, f: impl FnOnce(&mut Self) -> Result) -> Result {
		if !self.first {
			write!(self.writer, ",")?;
		}
		if self.options.indentation.is_some() {
			writeln!(self.writer)?;
			self.indent()?;
		}
		let key = deser_json::to_string(key).unwrap();
		self.color(key, Color::Green)?;
		write!(self.writer, ":")?;
		if self.options.indentation.is_some() {
			write!(self.writer, " ")?;
		}
		f(self)?;
		self.first = false;
		Ok(())
	}

	fn finish_map(&mut self) -> Result {
		self.indent -= 1;
		if !self.first && self.options.indentation.is_some() {
			write!(self.writer, ",")?;
			writeln!(self.writer)?;
			self.indent()?;
		}
		write!(self.writer, "}}")?;
		self.first = false;
		Ok(())
	}

	fn start_array(&mut self) -> Result {
		self.first = true;
		write!(self.writer, "[")?;
		self.indent += 1;
		Ok(())
	}

	fn array_value(&mut self, f: impl FnOnce(&mut Self) -> Result) -> Result {
		if !self.first {
			write!(self.writer, ",")?;
		}
		if self.options.indentation.is_some() {
			writeln!(self.writer)?;
			self.indent()?;
		}
		f(self)?;
		self.first = false;
		Ok(())
	}

	fn finish_array(&mut self) -> Result {
		self.indent -= 1;
		if !self.first && self.options.indentation.is_some() {
			write!(self.writer, ",")?;
			writeln!(self.writer)?;
			self.indent()?;
		}
		write!(self.writer, "]")?;
		self.first = false;
		Ok(())
	}

	pub fn value(&mut self, value: &tg::Value) -> Result {
		match value {
			tg::Value::Null => self.null(),
			tg::Value::Bool(v) => self.bool(*v),
			tg::Value::Number(v) => self.number(*v),
			tg::Value::String(v) => self.string(v),
			tg::Value::Array(v) => self.array(v),
			tg::Value::Map(v) => self.map(v),
			tg::Value::Object(v) => self.object(v),
			tg::Value::Bytes(v) => self.bytes(v),
			tg::Value::Mutation(v) => self.mutation(v),
			tg::Value::Module(v) => self.module_value(v),
			tg::Value::Template(v) => self.template(v),
			tg::Value::Placeholder(v) => self.placeholder(v),
			tg::Value::Secret(v) => self.secret(v),
		}
	}

	pub fn null(&mut self) -> Result {
		self.color("null", Color::Gray)
	}

	pub fn bool(&mut self, value: bool) -> Result {
		self.color(if value { "true" } else { "false" }, Color::Yellow)
	}

	pub fn number(&mut self, value: f64) -> Result {
		self.number_display(value)
	}

	fn number_display(&mut self, value: impl Display) -> Result {
		self.color(value, Color::Yellow)
	}

	pub fn string(&mut self, value: &str) -> Result {
		let value = deser_json::to_string(value).unwrap();
		self.color(value, Color::Green)
	}

	pub fn array(&mut self, value: &tg::value::Array) -> Result {
		self.depth += 1;
		self.start_array()?;
		for value in value {
			self.array_value(|s| s.value(value))?;
		}
		self.finish_array()?;
		self.depth -= 1;
		Ok(())
	}

	pub fn map(&mut self, value: &tg::value::Map) -> Result {
		self.depth += 1;
		self.start_map()?;
		for (key, value) in value {
			self.map_entry(key, |s| s.value(value))?;
		}
		self.finish_map()?;
		self.depth -= 1;
		Ok(())
	}

	pub fn object(&mut self, value: &tg::Object) -> Result {
		match value {
			tg::Object::Blob(v) => self.blob(v),
			tg::Object::Directory(v) => self.directory(v),
			tg::Object::File(v) => self.file(v),
			tg::Object::Symlink(v) => self.symlink(v),
			tg::Object::Graph(v) => self.graph(v),
			tg::Object::Command(v) => self.command(v),
			tg::Object::Error(v) => self.error(v),
		}
	}

	pub fn artifact(&mut self, value: &tg::Artifact) -> Result {
		match value {
			tg::Artifact::Directory(directory) => self.directory(directory),
			tg::Artifact::File(file) => self.file(file),
			tg::Artifact::Symlink(symlink) => self.symlink(symlink),
		}
	}

	pub fn blob(&mut self, value: &tg::Blob) -> Result {
		let state = value.state();
		let recurse = self.options.blobs && self.depth < self.options.depth.unwrap_or(u64::MAX);
		self.depth += 1;
		if let (Some(object), true) = (state.object(), recurse) {
			let object = object.unwrap_blob_ref();
			self.blob_object(object)?;
		} else {
			self.object_id(state)?;
		}
		self.depth -= 1;
		Ok(())
	}

	fn blob_object(&mut self, object: &tg::blob::Object) -> Result {
		self.call_start("blob")?;
		match object {
			tg::blob::Object::Leaf(object) => match std::str::from_utf8(&object.bytes) {
				Ok(text) => self.string(text)?,
				Err(_) => self.bytes(&object.bytes)?,
			},
			tg::blob::Object::Branch(object) => {
				self.start_map()?;
				self.map_entry("children", |s| {
					s.start_array()?;
					for child in &object.children {
						s.array_value(|s| {
							s.start_map()?;
							s.map_entry("length", |s| s.number_display(child.length))?;
							s.map_entry("blob", |s| s.blob(&child.blob))?;
							s.finish_map()
						})?;
					}
					s.finish_array()
				})?;
				self.finish_map()?;
			},
		}
		self.call_finish()?;
		Ok(())
	}

	pub fn directory(&mut self, value: &tg::Directory) -> Result {
		self.directory_inner(value, false)
	}

	fn directory_inner(&mut self, value: &tg::Directory, entry: bool) -> Result {
		let state = value.state();
		let recurse = self.depth < self.options.depth.unwrap_or(u64::MAX);
		self.depth += 1;
		if let (Some(object), true) = (state.object(), recurse) {
			let object = object.unwrap_directory_ref();
			if entry && let tg::directory::Object::Node(node) = object.as_ref() {
				self.directory_node_entries(node)?;
			} else {
				self.directory_object(object)?;
			}
		} else {
			self.object_id(state)?;
		}
		self.depth -= 1;
		Ok(())
	}

	fn directory_object(&mut self, object: &tg::directory::Object) -> Result {
		self.call_start("directory")?;
		match object {
			tg::directory::Object::Pointer(pointer) => {
				self.graph_pointer(pointer)?;
			},
			tg::directory::Object::Node(node) => {
				if !matches!(node, tg::graph::Directory::Leaf(leaf) if leaf.entries.is_empty()) {
					self.directory_node_entries(node)?;
				}
			},
		}
		self.call_finish()?;
		Ok(())
	}

	fn directory_node_entries(&mut self, node: &tg::directory::object::Node) -> Result {
		match node {
			tg::graph::Directory::Leaf(leaf) => {
				self.start_map()?;
				for (name, edge) in &leaf.entries {
					self.map_entry(name, |s| match edge {
						tg::graph::Edge::Object(tg::Artifact::Directory(directory)) => {
							s.directory_inner(directory, true)
						},
						tg::graph::Edge::Object(tg::Artifact::File(file)) => {
							s.file_inner(file, true)
						},
						_ => s.graph_edge_artifact(edge),
					})?;
				}
				self.finish_map()?;
			},
			tg::graph::Directory::Branch(branch) => {
				self.start_map()?;
				self.map_entry("children", |s| {
					s.start_array()?;
					for child in &branch.children {
						s.array_value(|s| {
							s.start_map()?;
							s.map_entry("directory", |s| s.graph_edge_directory(&child.directory))?;
							s.map_entry("count", |s| s.number_display(child.count))?;
							s.map_entry("last", |s| s.string(&child.last))?;
							s.finish_map()
						})?;
					}
					s.finish_array()
				})?;
				self.finish_map()?;
			},
		}
		Ok(())
	}

	fn directory_node(&mut self, directory: &tg::directory::object::Node, tag: bool) -> Result {
		self.start_map()?;
		if tag {
			self.map_entry("kind", |s| s.string("directory"))?;
		}
		match directory {
			tg::graph::Directory::Leaf(leaf) => {
				if !leaf.entries.is_empty() {
					self.map_entry("entries", |s| {
						s.start_map()?;
						for (name, edge) in &leaf.entries {
							s.map_entry(name, |s| s.graph_edge_artifact(edge))?;
						}
						s.finish_map()?;
						Ok(())
					})?;
				}
			},
			tg::graph::Directory::Branch(branch) => {
				self.map_entry("children", |s| {
					s.start_array()?;
					for child in &branch.children {
						s.array_value(|s| {
							s.start_map()?;
							s.map_entry("directory", |s| s.graph_edge_directory(&child.directory))?;
							s.map_entry("count", |s| s.number_display(child.count))?;
							s.map_entry("last", |s| s.string(&child.last))?;
							s.finish_map()
						})?;
					}
					s.finish_array()
				})?;
			},
		}
		self.finish_map()
	}

	pub fn file(&mut self, value: &tg::File) -> Result {
		self.file_inner(value, false)
	}

	fn file_inner(&mut self, value: &tg::File, entry: bool) -> Result {
		let state = value.state();
		let recurse = self.depth < self.options.depth.unwrap_or(u64::MAX);
		self.depth += 1;
		if let (Some(object), true) = (state.object(), recurse) {
			let object = object.unwrap_file_ref();
			self.file_object(object, entry)?;
		} else {
			self.object_id(state)?;
		}
		self.depth -= 1;
		Ok(())
	}

	fn file_object(&mut self, object: &tg::file::Object, entry: bool) -> Result {
		if let tg::file::Object::Node(file) = object
			&& file.dependencies.is_empty()
			&& !file.executable
			&& file.module.is_none()
		{
			if !entry {
				self.call_start("file")?;
			}
			self.file_contents(&file.contents)?;
			if !entry {
				self.call_finish()?;
			}
			return Ok(());
		}
		self.call_start("file")?;
		match object {
			tg::file::Object::Pointer(pointer) => self.graph_pointer(pointer)?,
			tg::file::Object::Node(node) => self.file_node(node, false)?,
		}
		self.call_finish()
	}

	fn file_contents(&mut self, blob: &tg::Blob) -> Result {
		match self.file_text(blob) {
			Some(text) => self.string(&text),
			None => self.blob(blob),
		}
	}

	fn file_text(&self, blob: &tg::Blob) -> Option<String> {
		if !self.options.blobs || self.depth >= self.options.depth.unwrap_or(u64::MAX) {
			return None;
		}
		let object = blob.state().object()?;
		let tg::blob::Object::Leaf(leaf) = object.unwrap_blob_ref().as_ref() else {
			return None;
		};

		// Preserve the leaf when parsing the string would split it into multiple chunks.
		if leaf.bytes.len() > tg::blob::MIN_LEAF_SIZE && tg::blob::chunks(&leaf.bytes).len() > 1 {
			return None;
		}

		String::from_utf8(leaf.bytes.to_vec()).ok()
	}

	fn file_node(&mut self, file: &tg::file::object::Node, tag: bool) -> Result {
		self.start_map()?;
		if tag {
			self.map_entry("kind", |s| s.string("file"))?;
		}
		let text = self.file_text(&file.contents);
		if text.as_deref() != Some("") {
			self.map_entry("contents", |s| match text {
				Some(text) => s.string(&text),
				None => s.blob(&file.contents),
			})?;
		}
		if !file.dependencies.is_empty() {
			self.map_entry("dependencies", |s| {
				s.start_map()?;
				for (reference, option) in &file.dependencies {
					s.map_entry(&reference.to_string(), |s| {
						let Some(dependency) = option else {
							s.null()?;
							return Ok(());
						};
						let has_options = Self::has_referent_options(&dependency.0.options);
						if let Some(node) = dependency.0.node()
							&& !has_options
						{
							return s.graph_edge_object(node);
						}
						s.start_map()?;
						if let Some(node) = dependency.0.node() {
							s.map_entry("node", |s| s.graph_edge_object(node))?;
						}
						if has_options {
							s.map_entry("options", |s| s.referent_options(&dependency.0.options))?;
						}
						s.finish_map()?;
						Ok(())
					})?;
				}
				s.finish_map()?;
				Ok(())
			})?;
		}
		if file.executable {
			self.map_entry("executable", |s| s.bool(file.executable))?;
		}
		if let Some(module) = &file.module {
			self.map_entry("module", |s| s.string(&module.to_string()))?;
		}
		self.finish_map()
	}

	pub fn symlink(&mut self, value: &tg::Symlink) -> Result {
		let state = value.state();
		let recurse = self.depth < self.options.depth.unwrap_or(u64::MAX);
		self.depth += 1;
		if let (Some(object), true) = (state.object(), recurse) {
			let object = object.unwrap_symlink_ref();
			self.symlink_object(object)?;
		} else {
			self.object_id(state)?;
		}
		self.depth -= 1;
		Ok(())
	}

	fn symlink_object(&mut self, object: &tg::symlink::Object) -> Result {
		self.call_start("symlink")?;
		match object {
			tg::symlink::Object::Pointer(pointer) => {
				self.graph_pointer(pointer)?;
			},
			tg::symlink::Object::Node(node) => match (&node.artifact, &node.path) {
				(None, Some(path)) => self.string(&path.to_string_lossy())?,
				(Some(tg::graph::Edge::Object(artifact)), None) => self.artifact(artifact)?,
				_ => self.symlink_node(node, false)?,
			},
		}
		self.call_finish()?;
		Ok(())
	}

	fn symlink_node(&mut self, symlink: &tg::symlink::object::Node, tag: bool) -> Result {
		self.start_map()?;
		if tag {
			self.map_entry("kind", |s| s.string("symlink"))?;
		}
		if let Some(artifact) = &symlink.artifact {
			self.map_entry("artifact", |s| s.graph_edge_artifact(artifact))?;
		}
		if let Some(path) = &symlink.path {
			self.map_entry("path", |s| s.string(path.to_string_lossy().as_ref()))?;
		}
		self.finish_map()
	}

	pub fn graph(&mut self, value: &tg::Graph) -> Result {
		let state = value.state();
		let recurse = self.depth < self.options.depth.unwrap_or(u64::MAX);
		self.depth += 1;
		if let (Some(object), true) = (state.object(), recurse) {
			let object = object.unwrap_graph_ref();
			self.graph_object(object)?;
		} else {
			self.object_id(state)?;
		}
		self.depth -= 1;
		Ok(())
	}

	fn graph_object(&mut self, object: &tg::graph::Object) -> Result {
		self.call_start("graph")?;
		self.start_map()?;
		match object {
			tg::graph::Object::Leaf(leaf) => {
				if !leaf.nodes.is_empty() {
					self.map_entry("nodes", |s| {
						s.start_array()?;
						for node in &leaf.nodes {
							s.array_value(|s| match node {
								tg::graph::Node::Directory(directory) => {
									s.directory_node(directory, true)
								},
								tg::graph::Node::File(file) => s.file_node(file, true),
								tg::graph::Node::Symlink(symlink) => s.symlink_node(symlink, true),
							})?;
						}
						s.finish_array()?;
						Ok(())
					})?;
				}
			},
			tg::graph::Object::Branch(branch) => {
				self.map_entry("children", |s| {
					s.start_array()?;
					for child in &branch.children {
						s.array_value(|s| {
							s.start_map()?;
							s.map_entry("count", |s| s.number_display(child.count))?;
							s.map_entry("graph", |s| s.graph(&child.graph))?;
							s.finish_map()?;
							Ok(())
						})?;
					}
					s.finish_array()?;
					Ok(())
				})?;
			},
		}
		self.finish_map()?;
		self.call_finish()?;
		Ok(())
	}

	fn graph_edge_object(&mut self, edge: &tg::graph::Edge<tg::Object>) -> Result {
		match edge {
			tg::graph::Edge::Index(index) => write!(self.writer, "{index}")?,
			tg::graph::Edge::Pointer(pointer) => {
				self.graph_pointer(pointer)?;
			},
			tg::graph::Edge::Object(object) => {
				self.object(object)?;
			},
		}
		Ok(())
	}

	fn graph_edge_artifact(&mut self, edge: &tg::graph::Edge<tg::Artifact>) -> Result {
		match edge {
			tg::graph::Edge::Index(index) => write!(self.writer, "{index}")?,
			tg::graph::Edge::Pointer(pointer) => {
				self.graph_pointer(pointer)?;
			},
			tg::graph::Edge::Object(object) => {
				self.artifact(object)?;
			},
		}
		Ok(())
	}

	fn graph_edge_directory(&mut self, edge: &tg::graph::Edge<tg::Directory>) -> Result {
		match edge {
			tg::graph::Edge::Index(index) => write!(self.writer, "{index}")?,
			tg::graph::Edge::Pointer(pointer) => {
				self.graph_pointer(pointer)?;
			},
			tg::graph::Edge::Object(object) => {
				self.directory(object)?;
			},
		}
		Ok(())
	}

	fn graph_pointer(&mut self, pointer: &tg::graph::Pointer) -> Result {
		self.start_map()?;
		self.map_entry("graph", |s| s.graph(&pointer.graph))?;
		self.map_entry("index", |s| s.number_display(pointer.index))?;
		self.map_entry("kind", |s| s.string(&pointer.kind.to_string()))?;
		self.finish_map()?;
		Ok(())
	}

	pub fn command(&mut self, value: &tg::Command) -> Result {
		let state = value.state();
		let recurse = self.depth < self.options.depth.unwrap_or(u64::MAX);
		self.depth += 1;
		if let (Some(object), true) = (state.object(), recurse) {
			let object = object.unwrap_command_ref();
			self.command_object(object)?;
		} else {
			self.object_id(state)?;
		}
		self.depth -= 1;
		Ok(())
	}

	pub fn error(&mut self, value: &tg::Error) -> Result {
		let state = value.state();
		let recurse = self.depth < self.options.depth.unwrap_or(u64::MAX);
		self.depth += 1;
		if let (Some(object), true) = (state.object(), recurse) {
			let object = object.unwrap_error_ref();
			self.error_object(object)?;
		} else {
			self.object_id(state)?;
		}
		self.depth -= 1;
		Ok(())
	}

	fn object_id(&mut self, state: &tg::object::State) -> Result {
		self.color(state.id(), Color::Blue)
	}

	pub fn referent<T>(&mut self, referent: &tg::Referent<T>) -> Result
	where
		T: Display,
	{
		let string = referent.to_string();
		if let Some((id, query)) = string.split_once('?') {
			self.color(id, Color::Blue)?;
			self.color(format_args!("?{query}"), Color::Gray)?;
		} else {
			self.color(string, Color::Blue)?;
		}
		Ok(())
	}

	fn error_object(&mut self, object: &tg::error::Object) -> Result {
		self.call_start("error")?;
		if let Some(message) = &object.message
			&& object.code.is_none()
			&& object.diagnostics.is_none()
			&& object.kind.is_none()
			&& object.location.is_none()
			&& object.source.is_none()
			&& object.stack.is_none()
			&& object.values.is_empty()
		{
			self.string(message)?;
			return self.call_finish();
		}
		self.start_map()?;
		if let Some(code) = &object.code {
			self.map_entry("code", |s| s.string(&code.to_string()))?;
		}
		if let Some(diagnostics) = &object.diagnostics {
			self.map_entry("diagnostics", |s| {
				s.start_array()?;
				for diagnostic in diagnostics {
					s.array_value(|s| s.error_diagnostic(diagnostic))?;
				}
				s.finish_array()
			})?;
		}
		if let Some(kind) = object.kind {
			let kind = tangram_util::json::to_value(&kind).unwrap();
			self.map_entry("kind", |s| s.string(kind.as_str().unwrap()))?;
		}
		if let Some(location) = &object.location {
			self.map_entry("location", |s| s.error_location(location))?;
		}
		if let Some(message) = &object.message {
			self.map_entry("message", |s| s.string(message))?;
		}
		if let Some(source) = &object.source {
			self.map_entry("source", |s| {
				let node = |s: &mut Self| match &source.node {
					tg::Either::Left(obj) => s.error_object(obj),
					tg::Either::Right(handle) => s.object_id(handle.state()),
				};
				if source.name == tg::Name::default() {
					return node(s);
				}
				s.start_map()?;
				s.map_entry("name", |s| s.name(&source.name))?;
				s.map_entry("node", node)?;
				s.finish_map()
			})?;
		}
		if let Some(stack) = &object.stack {
			self.map_entry("stack", |s| {
				s.start_array()?;
				for location in stack {
					s.array_value(|s| s.error_location(location))?;
				}
				s.finish_array()
			})?;
		}
		if !object.values.is_empty() {
			self.map_entry("values", |s| {
				s.start_map()?;
				for (key, value) in &object.values {
					s.map_entry(key, |s| s.string(value))?;
				}
				s.finish_map()
			})?;
		}
		self.finish_map()?;
		self.call_finish()?;
		Ok(())
	}

	fn name(&mut self, name: &tg::Name) -> Result {
		self.start_map()?;
		if let Some(custom) = &name.custom {
			self.map_entry("custom", |s| s.string(custom))?;
		}
		if let Some(id) = &name.id {
			self.map_entry("id", |s| s.string(&id.to_string()))?;
		}
		if let Some(path) = &name.path {
			self.map_entry("path", |s| s.string(&path.to_string_lossy()))?;
		}
		if let Some(tag) = &name.tag {
			self.map_entry("tag", |s| s.string(&tag.to_string()))?;
		}
		self.finish_map()
	}

	fn error_location(&mut self, location: &tg::error::Location) -> Result {
		self.start_map()?;
		self.map_entry("file", |s| s.error_file(&location.file))?;
		self.map_entry("range", |s| s.range(&location.range))?;
		if let Some(symbol) = &location.symbol {
			self.map_entry("symbol", |s| s.string(symbol))?;
		}
		self.finish_map()
	}

	fn error_file(&mut self, file: &tg::error::File) -> Result {
		match file {
			tg::error::File::Internal(path) => {
				self.start_map()?;
				self.map_entry("kind", |s| s.string("internal"))?;
				self.map_entry("value", |s| s.string(&path.to_string_lossy()))?;
				self.finish_map()
			},
			tg::error::File::Module(module) => {
				self.start_map()?;
				self.map_entry("kind", |s| s.string("module"))?;
				self.map_entry("value", |s| s.module(module))?;
				self.finish_map()
			},
		}
	}

	fn error_diagnostic(&mut self, diagnostic: &tg::Diagnostic) -> Result {
		self.start_map()?;
		if let Some(location) = &diagnostic.location {
			self.map_entry("location", |s| s.location(location))?;
		}
		self.map_entry("message", |s| s.string(&diagnostic.message))?;
		self.map_entry("severity", |s| s.string(&diagnostic.severity.to_string()))?;
		self.finish_map()
	}

	fn location(&mut self, location: &tg::module::Location) -> Result {
		self.start_map()?;
		self.map_entry("module", |s| s.module(&location.module))?;
		self.map_entry("range", |s| s.range(&location.range))?;
		self.finish_map()
	}

	fn range(&mut self, range: &tg::Range) -> Result {
		self.start_map()?;
		self.map_entry("start", |s| s.position(range.start))?;
		self.map_entry("end", |s| s.position(range.end))?;
		self.finish_map()
	}

	fn position(&mut self, position: tg::Position) -> Result {
		self.start_map()?;
		self.map_entry("line", |s| s.number_display(position.line))?;
		self.map_entry("character", |s| s.number_display(position.character))?;
		self.finish_map()
	}

	fn command_object(&mut self, object: &tg::command::Object) -> Result {
		self.call_start("command")?;
		self.start_map()?;
		if !object.args.is_empty() {
			self.map_entry("args", |s| {
				s.start_array()?;
				for arg in &object.args {
					s.array_value(|s| s.command_arg(arg))?;
				}
				s.finish_array()
			})?;
		}
		if let Some(cwd) = &object.cwd {
			self.map_entry("cwd", |s| s.string(cwd.to_string_lossy().as_ref()))?;
		}
		if !object.env.is_empty() {
			self.map_entry("env", |s| {
				s.start_map()?;
				for (key, value) in &object.env {
					s.map_entry(key, |s| s.command_arg(value))?;
				}
				s.finish_map()
			})?;
		}
		self.map_entry("executable", |s| s.command_executable(&object.executable))?;
		self.map_entry("host", |s| s.string(&object.host))?;
		if let Some(stdin) = &object.stdin {
			self.map_entry("stdin", |s| s.blob(stdin))?;
		}
		if let Some(user) = &object.user {
			self.map_entry("user", |s| s.string(user))?;
		}
		self.finish_map()?;
		self.call_finish()?;
		Ok(())
	}

	pub fn command_arg(&mut self, arg: &tg::command::Value) -> Result {
		let (kind, value) = match arg {
			tg::command::Value::String(value) if super::command_arg_fields(value).is_none() => {
				return self.value(value);
			},
			tg::command::Value::String(value) => ("string", value),
			tg::command::Value::Value(value) => ("value", value),
		};
		self.start_map()?;
		self.map_entry("kind", |s| s.string(kind))?;
		self.map_entry("value", |s| s.value(value))?;
		self.finish_map()
	}

	pub fn command_executable(&mut self, executable: &tg::command::Executable) -> Result {
		match (&executable.artifact, &executable.path) {
			(None, Some(path)) => return self.string(&path.to_string_lossy()),
			(Some(artifact), None) => return self.artifact(artifact),
			_ => {},
		}
		self.start_map()?;
		if let Some(artifact) = &executable.artifact {
			self.map_entry("artifact", |s| s.artifact(artifact))?;
		}
		if let Some(path) = &executable.path {
			self.map_entry("path", |s| s.string(path.to_string_lossy().as_ref()))?;
		}
		self.finish_map()
	}

	pub fn module(&mut self, value: &tg::Module) -> Result {
		let referent = &value.referent;
		self.start_map()?;
		self.map_entry("kind", |s| s.string(&value.kind.to_string()))?;
		self.map_entry("referent", |s| {
			s.start_map()?;
			s.map_entry("node", |s| match &referent.node {
				tg::module::Source::Edge(edge) => s.graph_edge_object(edge),
				tg::module::Source::Path(path) => s.string(path.to_string_lossy().as_ref()),
			})?;
			if Self::has_referent_options(&referent.options) {
				s.map_entry("options", |s| s.referent_options(&referent.options))?;
			}
			s.finish_map()?;
			Ok(())
		})?;
		self.finish_map()?;
		Ok(())
	}

	pub fn module_value(&mut self, value: &tg::Module) -> Result {
		self.call_start("module")?;
		self.module(value)?;
		self.call_finish()
	}

	fn has_referent_options(options: &tg::referent::Options) -> bool {
		// Omit transient ancestor hints from stored value displays.
		options.id.is_some()
			|| options.location.is_some()
			|| options.name.is_some()
			|| options.path.is_some()
			|| options.store.is_some()
			|| options.tag.is_some()
	}

	pub fn referent_options(&mut self, options: &tg::referent::Options) -> Result {
		self.start_map()?;
		if let Some(id) = &options.id {
			self.map_entry("id", |s| s.string(&id.to_string()))?;
		}
		if let Some(location) = &options.location {
			self.map_entry("location", |s| s.string(&location.to_string()))?;
		}
		if let Some(name) = &options.name {
			self.map_entry("name", |s| s.string(name))?;
		}
		if let Some(path) = &options.path {
			self.map_entry("path", |s| s.string(path.to_string_lossy().as_ref()))?;
		}
		if let Some(store) = &options.store {
			self.map_entry("store", |s| s.string(&store.to_string()))?;
		}
		if let Some(tag) = &options.tag {
			self.map_entry("tag", |s| s.string(&tag.to_string()))?;
		}
		self.finish_map()
	}

	pub fn bytes(&mut self, value: &Bytes) -> Result {
		self.call_start("bytes")?;
		self.string(&data_encoding::BASE64.encode(value))?;
		self.call_finish()?;
		Ok(())
	}

	pub fn mutation(&mut self, value: &tg::Mutation) -> Result {
		self.depth += 1;
		self.call_start("mutation")?;
		self.start_map()?;
		match value {
			tg::Mutation::Unset => {
				self.map_entry("kind", |s| s.string("unset"))?;
			},
			tg::Mutation::Set { value } => {
				self.map_entry("kind", |s| s.string("set"))?;
				self.map_entry("value", |s| s.value(value.as_ref()))?;
			},
			tg::Mutation::SetIfUnset { value } => {
				self.map_entry("kind", |s| s.string("set_if_unset"))?;
				self.map_entry("value", |s| s.value(&value.as_ref().clone()))?;
			},
			tg::Mutation::Prepend { values } => {
				self.map_entry("kind", |s| s.string("prepend"))?;
				self.map_entry("values", |s| s.array(values))?;
			},
			tg::Mutation::Append { values } => {
				self.map_entry("kind", |s| s.string("append"))?;
				self.map_entry("values", |s| s.array(values))?;
			},
			tg::Mutation::Prefix {
				template,
				separator,
			} => {
				self.map_entry("kind", |s| s.string("prefix"))?;
				if let Some(separator) = separator {
					self.map_entry("separator", |s| s.string(separator))?;
				}
				self.map_entry("template", |s| s.template(template))?;
			},
			tg::Mutation::Suffix {
				template,
				separator,
			} => {
				self.map_entry("kind", |s| s.string("suffix"))?;
				if let Some(separator) = separator {
					self.map_entry("separator", |s| s.string(separator))?;
				}
				self.map_entry("template", |s| s.template(template))?;
			},
			tg::Mutation::Merge { value } => {
				self.map_entry("kind", |s| s.string("merge"))?;
				self.map_entry("value", |s| s.map(value))?;
			},
		}
		self.finish_map()?;
		self.call_finish()?;
		self.depth -= 1;
		Ok(())
	}

	pub fn template(&mut self, value: &tg::Template) -> Result {
		self.depth += 1;
		self.call_start("template")?;
		for (index, component) in value.components.iter().enumerate() {
			if index > 0 {
				write!(self.writer, ",")?;
				if self.options.indentation.is_some() {
					write!(self.writer, " ")?;
				}
			}
			match component {
				tg::template::Component::Artifact(artifact) => self.artifact(artifact)?,
				tg::template::Component::Placeholder(placeholder) => {
					self.placeholder(placeholder)?;
				},
				tg::template::Component::Secret(secret) => self.secret(secret)?,
				tg::template::Component::String(string) => self.string(string)?,
			}
		}
		self.call_finish()?;
		self.depth -= 1;
		Ok(())
	}

	pub fn placeholder(&mut self, value: &tg::Placeholder) -> Result {
		self.call_start("placeholder")?;
		self.string(&value.name)?;
		self.call_finish()?;
		Ok(())
	}

	pub fn secret(&mut self, value: &tg::Secret) -> Result {
		self.call_start("secret")?;
		self.string(&value.selector.to_string())?;
		if let Some(checksum) = &value.checksum {
			write!(self.writer, ", ")?;
			self.string(&checksum.to_string())?;
		}
		self.call_finish()?;
		Ok(())
	}
}
