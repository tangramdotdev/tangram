use {
	crate::prelude::*,
	bytes::Bytes,
	num::ToPrimitive as _,
	std::{collections::BTreeMap, path::PathBuf},
	winnow::{
		ascii::float,
		combinator::{alt, cut_err, delimited, opt, preceded, repeat, separated, separated_pair},
		prelude::*,
		token::{any, none_of, take, take_while},
	},
};

type Input<'a> = winnow::stream::LocatingSlice<&'a str>;

pub fn parse(input: &str) -> tg::Result<tg::Value> {
	value(&mut Input::new(input))
		.map_err(|error| tg::error!("{}", error.into_inner().unwrap().to_string()))
}

fn value(input: &mut Input) -> ModalResult<tg::Value> {
	delimited(whitespace, value_inner, whitespace).parse_next(input)
}

fn value_inner(input: &mut Input) -> ModalResult<tg::Value> {
	alt((
		alt((
			null.value(tg::Value::Null),
			bool_.map(tg::Value::Bool),
			number.map(tg::Value::Number),
			string.map(tg::Value::String),
			array.map(tg::Value::Array),
		)),
		alt((
			map.map(tg::Value::Map),
			object.map(tg::Value::Object),
			bytes.map(tg::Value::Bytes),
			mutation.map(tg::Value::Mutation),
			module.map(tg::Value::Module),
			template.map(tg::Value::Template),
			placeholder.map(tg::Value::Placeholder),
			secret.map(tg::Value::Secret),
		)),
	))
	.parse_next(input)
}

fn null(input: &mut Input) -> ModalResult<()> {
	"null".value(()).parse_next(input)
}

fn bool_(input: &mut Input) -> ModalResult<bool> {
	alt(("true".value(true), "false".value(false))).parse_next(input)
}

fn number(input: &mut Input) -> ModalResult<f64> {
	float.parse_next(input)
}

fn string(input: &mut Input) -> ModalResult<String> {
	let string = repeat(0.., char_).fold(String::new, |mut s, c| {
		s.push(c);
		s
	});
	delimited('"', cut_err(string), '"').parse_next(input)
}

fn char_(input: &mut Input) -> ModalResult<char> {
	let c = none_of('"').parse_next(input)?;
	if c == '\\' {
		let c = alt((
			any.try_map(|c| {
				let c = match c {
					'"' | '\\' | '/' => c,
					'b' => '\x08',
					'f' => '\x0C',
					'n' => '\n',
					'r' => '\r',
					't' => '\t',
					_ => {
						return Err(tg::error!("invalid char"));
					},
				};
				Ok(c)
			}),
			preceded('u', unicode_escape),
		))
		.parse_next(input)?;
		return Ok(c);
	}
	Ok(c)
}

fn unicode_escape(input: &mut Input) -> ModalResult<char> {
	alt((
		u16_hex
			.verify(|cp| !(0xD800..0xE000).contains(cp))
			.map(u32::from),
		separated_pair(u16_hex, "\\u", u16_hex)
			.verify(|(high, low)| (0xD800..0xDC00).contains(high) && (0xDC00..0xE000).contains(low))
			.map(|(high, low)| {
				let high_ten = u32::from(high) - 0xD800;
				let low_ten = u32::from(low) - 0xDC00;
				(high_ten << 10) + low_ten + 0x10000
			}),
	))
	.verify_map(std::char::from_u32)
	.parse_next(input)
}

fn u16_hex(input: &mut Input) -> ModalResult<u16> {
	take(4usize)
		.verify_map(|s| u16::from_str_radix(s, 16).ok())
		.parse_next(input)
}

fn array(input: &mut Input) -> ModalResult<tg::value::Array> {
	delimited(
		('[', whitespace),
		cut_err(separated(0.., value, (whitespace, ',', whitespace))),
		(whitespace, opt(","), whitespace, ']'),
	)
	.parse_next(input)
}

fn map(input: &mut Input) -> ModalResult<tg::value::Map> {
	delimited(
		('{', whitespace),
		cut_err(separated(
			0..,
			separated_pair(string, (whitespace, ':', whitespace), value),
			(whitespace, ',', whitespace),
		)),
		(whitespace, opt(","), whitespace, '}'),
	)
	.parse_next(input)
}

#[cfg(test)]
fn id(input: &mut Input) -> ModalResult<tg::id::Id> {
	(id_kind, "_", "0", id_body)
		.verify_map(|(kind, _, version, body)| match version {
			"0" => Some(tg::Id::new(kind, body)),
			_ => None,
		})
		.parse_next(input)
}

#[cfg(test)]
fn id_kind(input: &mut Input) -> ModalResult<tg::id::Kind> {
	alt((
		alt((
			alt(("blb", "blob")).value(tg::id::Kind::Blob),
			alt(("dir", "directory")).value(tg::id::Kind::Directory),
			alt(("fil", "file")).value(tg::id::Kind::File),
			alt(("sym", "symlink")).value(tg::id::Kind::Symlink),
			alt(("gph", "graph")).value(tg::id::Kind::Graph),
		)),
		alt((
			alt(("cmd", "command")).value(tg::id::Kind::Command),
			alt(("err", "error")).value(tg::id::Kind::Error),
			alt(("sbx", "sandbox")).value(tg::id::Kind::Sandbox),
			alt(("pcs", "process")).value(tg::id::Kind::Process),
			alt(("usr", "user")).value(tg::id::Kind::User),
		)),
	))
	.parse_next(input)
}

#[cfg(test)]
fn id_body(input: &mut Input) -> ModalResult<tg::id::Body> {
	alt((
		preceded("0", id_body_inner)
			.verify_map(|bytes| bytes.try_into().map(tg::id::Body::UuidV7).ok()),
		preceded("1", id_body_inner)
			.verify_map(|bytes| bytes.try_into().map(tg::id::Body::Blake3).ok()),
	))
	.parse_next(input)
}

#[cfg(test)]
fn id_body_inner(input: &mut Input) -> ModalResult<Vec<u8>> {
	const ENCODING: data_encoding::Encoding = data_encoding_macro::new_encoding! {
		symbols: "0123456789abcdefghjkmnpqrstvwxyz",
	};
	repeat(
		0..,
		winnow::token::one_of(|c| "0123456789abcdefghjkmnpqrstvwxyz".contains(c)),
	)
	.fold(String::new, |mut string, c| {
		string.push(c);
		string
	})
	.verify_map(|string| ENCODING.decode(string.as_bytes()).ok())
	.parse_next(input)
}

fn object(input: &mut Input) -> ModalResult<tg::Object> {
	alt((
		preceded(
			("tg", whitespace, ".", whitespace),
			alt((blob, directory, file, symlink, graph, command, error)),
		),
		object_id_with_token,
	))
	.parse_next(input)
}

fn object_id_with_token(input: &mut Input) -> ModalResult<tg::Object> {
	repeat::<_, _, (), _, _>(
		1..,
		alt((
			delimited('[', take_while(0.., |c| c != ']'), ']').void(),
			take_while(1.., |c: char| {
				!c.is_whitespace() && !matches!(c, ',' | '[' | ']' | '}' | ')')
			})
			.void(),
		)),
	)
	.take()
	.verify_map(|string: &str| {
		let referent = string.parse::<tg::Referent<tg::object::Id>>().ok()?;
		let options = &referent.options;
		if options.id.is_some()
			|| options.name.is_some()
			|| options.path.is_some()
			|| options.store.is_some()
			|| options.tag.is_some()
		{
			return None;
		}
		let object = tg::Object::with_referent(referent);
		Some(object)
	})
	.parse_next(input)
}

fn blob(input: &mut Input) -> ModalResult<tg::Object> {
	preceded(
		("blob", whitespace, "(", whitespace),
		cut_err(delimited(
			whitespace,
			alt((blob_leaf, blob_branch)),
			(whitespace, ")"),
		)),
	)
	.parse_next(input)
}

fn blob_leaf(input: &mut Input) -> ModalResult<tg::Object> {
	string
		.map(|s| {
			let bytes = Bytes::from(s.into_bytes());
			let leaf = tg::blob::object::Leaf { bytes };
			let object = tg::blob::Object::Leaf(leaf);
			tg::Blob::with_object(object).into()
		})
		.parse_next(input)
}

fn blob_branch(input: &mut Input) -> ModalResult<tg::Object> {
	delimited(
		("{", whitespace),
		cut_err(separated(
			0..,
			separated_pair(
				string,
				(whitespace, ":", whitespace),
				|input: &mut Input| {
					alt((
						preceded(
							("length", whitespace, ":", whitespace),
							number.map(|value| ("length", tg::Value::Number(value))),
						),
						preceded(
							("blob", whitespace, ":", whitespace),
							value.map(|value| ("blob", value)),
						),
					))
					.parse_next(input)
				},
			),
			(whitespace, ",", whitespace),
		)),
		(whitespace, opt(","), whitespace, "}"),
	)
	.try_map(|entries: Vec<(String, (&str, tg::Value))>| {
		let mut length = None;
		let mut blob = None;
		for (key, (field, value)) in entries {
			match (key.as_str(), field) {
				("length", "length") => {
					let n = value
						.try_unwrap_number_ref()
						.map_err(|_| tg::error!("expected number for length"))?;
					length = Some(
						n.to_u64()
							.ok_or_else(|| tg::error!("length must be a positive integer"))?,
					);
				},
				("blob", "blob") => {
					let value = value
						.try_unwrap_object_ref()
						.map_err(|_| tg::error!("expected object for blob"))?;
					let value = value
						.try_unwrap_blob_ref()
						.map_err(|_| tg::error!("expected blob object for blob field"))?;
					blob = Some(value.clone());
				},
				_ => {
					return Err(tg::error!("unexpected field in blob branch: {}", key));
				},
			}
		}
		let length = length.ok_or_else(|| tg::error!("missing length field"))?;
		let blob = blob.ok_or_else(|| tg::error!("missing blob field"))?;
		let child = tg::blob::object::Child { blob, length };
		let branch = tg::blob::object::Branch {
			children: vec![child],
		};
		let object = tg::blob::Object::Branch(branch);
		Ok(tg::Blob::with_object(object).into())
	})
	.parse_next(input)
}

fn directory(input: &mut Input) -> ModalResult<tg::Object> {
	preceded(
		("directory", whitespace, "(", whitespace),
		cut_err(delimited(
			whitespace,
			alt((directory_pointer, directory_node)),
			(whitespace, ")"),
		)),
	)
	.parse_next(input)
}

fn directory_pointer(input: &mut Input) -> ModalResult<tg::Object> {
	graph_pointer
		.map(|pointer| {
			let object = tg::directory::Object::Pointer(pointer);
			tg::Directory::with_object(object).into()
		})
		.parse_next(input)
}

fn directory_node(input: &mut Input) -> ModalResult<tg::Object> {
	alt((
		// Branch directory: { children: [...] }
		delimited(
			("{", whitespace, "children", whitespace, ":", whitespace),
			cut_err(directory_branch_children),
			(whitespace, opt(","), whitespace, "}"),
		)
		.map(|children: Vec<tg::graph::DirectoryChild>| {
			let branch = tg::graph::DirectoryBranch { children };
			let node = tg::graph::Directory::Branch(branch);
			let object = tg::directory::Object::Node(node);
			tg::Directory::with_object(object).into()
		}),
		// Leaf directory: { "name": entry, ... }
		delimited(
			("{", whitespace),
			cut_err(separated(
				0..,
				separated_pair(string, (whitespace, ":", whitespace), directory_node_entry),
				(whitespace, ",", whitespace),
			)),
			(whitespace, opt(","), whitespace, "}"),
		)
		.map(|entries: Vec<(String, tg::graph::Edge<tg::Artifact>)>| {
			let entries = entries.into_iter().collect::<BTreeMap<_, _>>();
			let node = tg::graph::Directory::with_entries(entries);
			let object = tg::directory::Object::Node(node);
			tg::Directory::with_object(object).into()
		}),
		// Empty directory
		whitespace.map(|()| {
			let node = tg::graph::Directory::with_entries(BTreeMap::new());
			let object = tg::directory::Object::Node(node);
			tg::Directory::with_object(object).into()
		}),
	))
	.parse_next(input)
}

fn directory_branch_children(input: &mut Input) -> ModalResult<Vec<tg::graph::DirectoryChild>> {
	delimited(
		("[", whitespace),
		separated(0.., directory_branch_child, (whitespace, ",", whitespace)),
		(whitespace, opt(","), whitespace, "]"),
	)
	.parse_next(input)
}

fn directory_branch_child(input: &mut Input) -> ModalResult<tg::graph::DirectoryChild> {
	delimited(
		("{", whitespace),
		(
			preceded(
				("directory", whitespace, ":", whitespace),
				graph_edge_directory,
			),
			preceded(
				(
					whitespace, ",", whitespace, "count", whitespace, ":", whitespace,
				),
				number,
			),
			preceded(
				(
					whitespace, ",", whitespace, "last", whitespace, ":", whitespace,
				),
				string,
			),
			(whitespace, opt(",")),
		),
		(whitespace, "}"),
	)
	.try_map(|(directory, count, last, _)| {
		let count = count
			.to_u64()
			.ok_or_else(|| tg::error!("expected count to be a non-negative integer"))?;
		Ok::<_, tg::Error>(tg::graph::DirectoryChild {
			directory,
			count,
			last,
		})
	})
	.parse_next(input)
}

fn directory_node_entry(input: &mut Input) -> ModalResult<tg::graph::Edge<tg::Artifact>> {
	alt((
		string.map(|s| {
			let blob = tg::Blob::with_bytes(s.into_bytes());
			let node = tg::graph::File {
				contents: blob,
				dependencies: BTreeMap::new(),
				executable: false,
				module: None,
			};
			let object = tg::file::Object::Node(node);
			let file = tg::File::with_object(object);
			tg::graph::Edge::Object(tg::Artifact::File(file))
		}),
		graph_edge_artifact,
	))
	.parse_next(input)
}

fn file(input: &mut Input) -> ModalResult<tg::Object> {
	preceded(
		("file", whitespace, "(", whitespace),
		cut_err(delimited(
			whitespace,
			alt((file_pointer, file_node, file_string)),
			(whitespace, ")"),
		)),
	)
	.parse_next(input)
}

fn file_string(input: &mut Input) -> ModalResult<tg::Object> {
	string
		.map(|s| {
			let blob = tg::Blob::with_bytes(s.into_bytes());
			let node = tg::graph::File {
				contents: blob,
				dependencies: BTreeMap::new(),
				executable: false,
				module: None,
			};
			let object = tg::file::Object::Node(node);
			tg::File::with_object(object).into()
		})
		.parse_next(input)
}

fn file_pointer(input: &mut Input) -> ModalResult<tg::Object> {
	graph_pointer
		.map(|pointer| {
			let object = tg::file::Object::Pointer(pointer);
			tg::File::with_object(object).into()
		})
		.parse_next(input)
}

fn file_node(input: &mut Input) -> ModalResult<tg::Object> {
	delimited(
		("{", whitespace),
		cut_err(separated(
			0..,
			separated_pair(string, (whitespace, ":", whitespace), value),
			(whitespace, ",", whitespace),
		)),
		(whitespace, opt(","), whitespace, "}"),
	)
	.try_map(|entries: Vec<(String, tg::Value)>| {
		let mut contents = None;
		let mut dependencies = BTreeMap::new();
		let mut executable = false;
		let mut module = None;
		for (key, value) in entries {
			match key.as_str() {
				"contents" => {
					let blob = if let Ok(s) = value.try_unwrap_string_ref() {
						tg::Blob::with_bytes(s.as_bytes().to_vec())
					} else {
						let object = value
							.try_unwrap_object_ref()
							.map_err(|_| tg::error!("expected object or string for contents"))?;
						let blob = object
							.try_unwrap_blob_ref()
							.map_err(|_| tg::error!("expected blob object for contents"))?;
						blob.clone()
					};
					contents = Some(blob);
				},
				"dependencies" => {
					let map = value
						.try_unwrap_map_ref()
						.map_err(|_| tg::error!("expected map for dependencies"))?;
					for (key, value) in map {
						let reference = key
							.parse::<tg::Reference>()
							.map_err(|error| tg::error!(!error, "invalid reference key"))?;
						let option = if value.is_null() {
							None
						} else {
							let value = value
								.try_unwrap_map_ref()
								.map_err(|_| tg::error!("expected map for dependency"))?;
							Some(parse_dependency(value)?)
						};
						dependencies.insert(reference, option);
					}
				},
				"executable" => {
					let value = value
						.try_unwrap_bool_ref()
						.map_err(|_| tg::error!("expected boolean for executable"))?;
					executable = *value;
				},
				"module" => {
					let value = value
						.try_unwrap_string_ref()
						.map_err(|_| tg::error!("expected a string for module"))?
						.parse()
						.map_err(|_| tg::error!("expected a module kind"))?;
					module.replace(value);
				},
				_ => {
					return Err(tg::error!("unexpected field in file: {}", key));
				},
			}
		}
		let contents = contents.ok_or_else(|| tg::error!("missing contents field"))?;
		let node = tg::graph::File {
			contents,
			dependencies,
			executable,
			module,
		};
		let object = tg::file::Object::Node(node);
		Ok(tg::File::with_object(object).into())
	})
	.parse_next(input)
}

fn symlink(input: &mut Input) -> ModalResult<tg::Object> {
	preceded(
		("symlink", whitespace, "(", whitespace),
		cut_err(delimited(
			whitespace,
			alt((symlink_pointer, symlink_node)),
			(whitespace, ")"),
		)),
	)
	.parse_next(input)
}

fn symlink_pointer(input: &mut Input) -> ModalResult<tg::Object> {
	graph_pointer
		.map(|pointer| {
			let object = tg::symlink::Object::Pointer(pointer);
			tg::Symlink::with_object(object).into()
		})
		.parse_next(input)
}

fn symlink_node(input: &mut Input) -> ModalResult<tg::Object> {
	delimited(
		("{", whitespace),
		cut_err(separated(
			0..,
			separated_pair(string, (whitespace, ":", whitespace), value),
			(whitespace, ",", whitespace),
		)),
		(whitespace, opt(","), whitespace, "}"),
	)
	.try_map(|entries: Vec<(String, tg::Value)>| {
		let mut artifact = None;
		let mut path = None;
		for (key, value) in entries {
			match key.as_str() {
				"artifact" => {
					let value = value
						.try_unwrap_object_ref()
						.map_err(|_| tg::error!("expected object for artifact"))?;
					let value = tg::Artifact::try_from(value.clone())
						.map_err(|error| tg::error!(!error, "expected artifact object"))?;
					artifact = Some(tg::graph::Edge::Object(value));
				},
				"path" => {
					let value = value
						.try_unwrap_string_ref()
						.map_err(|_| tg::error!("expected string for path"))?;
					path = Some(PathBuf::from(value));
				},
				_ => {
					return Err(tg::error!("unexpected field in symlink: {}", key));
				},
			}
		}
		let node = tg::graph::Symlink { artifact, path };
		let object = tg::symlink::Object::Node(node);
		Ok(tg::Symlink::with_object(object).into())
	})
	.parse_next(input)
}

fn graph(input: &mut Input) -> ModalResult<tg::Object> {
	preceded(
		("graph", whitespace, "(", whitespace),
		cut_err(delimited(whitespace, graph_inner, (whitespace, ")"))),
	)
	.parse_next(input)
}

fn graph_inner(input: &mut Input) -> ModalResult<tg::Object> {
	delimited(
		("{", whitespace),
		cut_err(separated(
			0..,
			separated_pair(string, (whitespace, ":", whitespace), value),
			(whitespace, ",", whitespace),
		)),
		(whitespace, opt(","), whitespace, "}"),
	)
	.try_map(|entries: Vec<(String, tg::Value)>| {
		let mut children = None;
		let mut nodes = Vec::new();
		for (key, value) in entries {
			match key.as_str() {
				"children" => {
					let value = value
						.try_unwrap_array_ref()
						.map_err(|_| tg::error!("expected array for children"))?;
					let mut children_ = Vec::new();
					for child in value {
						let child = child
							.try_unwrap_map_ref()
							.map_err(|_| tg::error!("expected object for graph child"))?;
						let count = child
							.get("count")
							.ok_or_else(|| tg::error!("missing count in graph child"))?
							.try_unwrap_number_ref()
							.map_err(|_| tg::error!("expected number for count"))?
							.to_u64()
							.ok_or_else(|| tg::error!("count must be a positive integer"))?;
						let graph = child
							.get("graph")
							.ok_or_else(|| tg::error!("missing graph in graph child"))?
							.try_unwrap_object_ref()
							.map_err(|_| tg::error!("expected graph object for graph"))?
							.try_unwrap_graph_ref()
							.map_err(|_| tg::error!("expected graph object for graph"))?
							.clone();
						children_.push(tg::graph::Child { count, graph });
					}
					children = Some(children_);
				},
				"nodes" => {
					let value = value
						.try_unwrap_array_ref()
						.map_err(|_| tg::error!("expected array for nodes"))?;
					for node in value {
						let value = node
							.try_unwrap_map_ref()
							.map_err(|_| tg::error!("expected object for node in nodes array"))?;
						let node = parse_graph_node(value)?;
						nodes.push(node);
					}
				},
				_ => {
					return Err(tg::error!("unexpected field in graph: {}", key));
				},
			}
		}
		let object = if let Some(children) = children {
			if !nodes.is_empty() {
				return Err(tg::error!("expected either nodes or children in graph"));
			}
			tg::graph::Object::Branch(tg::graph::Branch { children })
		} else {
			tg::graph::Object::Leaf(tg::graph::Leaf { nodes })
		};
		Ok(tg::Graph::with_object(object).into())
	})
	.parse_next(input)
}

fn command(input: &mut Input) -> ModalResult<tg::Object> {
	preceded(
		("command", whitespace, "(", whitespace),
		cut_err(delimited(whitespace, command_inner, (whitespace, ")"))),
	)
	.parse_next(input)
}

fn command_inner(input: &mut Input) -> ModalResult<tg::Object> {
	delimited(
		("{", whitespace),
		cut_err(separated(
			0..,
			separated_pair(string, (whitespace, ":", whitespace), value),
			(whitespace, ",", whitespace),
		)),
		(whitespace, opt(","), whitespace, "}"),
	)
	.try_map(|entries: Vec<(String, tg::Value)>| {
		let mut args = Vec::new();
		let mut cwd = None;
		let mut env = BTreeMap::new();
		let mut executable = None;
		let mut host = None;
		for (key, value) in entries {
			match key.as_str() {
				"args" => {
					let value = value
						.try_unwrap_array_ref()
						.map_err(|_| tg::error!("expected array for args"))?;
					args = value
						.iter()
						.map(parse_command_arg)
						.collect::<tg::Result<_>>()?;
				},
				"cwd" => {
					let value = value
						.try_unwrap_string_ref()
						.map_err(|_| tg::error!("expected string for cwd"))?;
					cwd = Some(PathBuf::from(value));
				},
				"env" => {
					let value = value
						.try_unwrap_map_ref()
						.map_err(|_| tg::error!("expected map for env"))?;
					env = value
						.iter()
						.map(|(key, value)| Ok((key.clone(), parse_command_arg(value)?)))
						.collect::<tg::Result<_>>()?;
				},
				"executable" => {
					executable = Some(parse_executable(&value)?);
				},
				"host" => {
					let value = value
						.try_unwrap_string_ref()
						.map_err(|_| tg::error!("expected string for host"))?;
					host = Some(value.clone());
				},
				_ => {
					return Err(tg::error!("unexpected field in command: {}", key));
				},
			}
		}
		let executable = executable.ok_or_else(|| tg::error!("missing executable field"))?;
		let host = host.ok_or_else(|| tg::error!("missing host field"))?;
		let object = tg::command::Object {
			args,
			cwd,
			env,
			executable,
			host,
			stdin: None,
			user: None,
		};
		Ok(tg::Command::with_object(object).into())
	})
	.parse_next(input)
}

fn error(input: &mut Input) -> ModalResult<tg::Object> {
	preceded(
		("error", whitespace, "(", whitespace),
		cut_err(delimited(whitespace, error_inner, (whitespace, ")"))),
	)
	.parse_next(input)
}

fn error_inner(input: &mut Input) -> ModalResult<tg::Object> {
	delimited(
		("{", whitespace),
		cut_err(separated(
			0..,
			separated_pair(string, (whitespace, ":", whitespace), value),
			(whitespace, ",", whitespace),
		)),
		(whitespace, opt(","), whitespace, "}"),
	)
	.try_map(|entries: Vec<(String, tg::Value)>| {
		let mut code = None;
		let mut diagnostics = None;
		let mut kind = None;
		let mut location = None;
		let mut message = None;
		let mut source = None;
		let mut stack = None;
		let mut values = BTreeMap::new();
		for (key, value) in entries {
			match key.as_str() {
				"code" => {
					let value = value
						.try_unwrap_string_ref()
						.map_err(|_| tg::error!("expected string for code"))?;
					code = Some(
						value
							.parse()
							.map_err(|error| tg::error!(!error, "failed to parse code"))?,
					);
				},
				"diagnostics" => {
					let value = value
						.try_unwrap_array_ref()
						.map_err(|_| tg::error!("expected array for diagnostics"))?;
					let diagnostics_ = value
						.iter()
						.map(parse_diagnostic)
						.collect::<tg::Result<Vec<_>>>()?;
					diagnostics = Some(diagnostics_);
				},
				"kind" => {
					let value = value
						.try_unwrap_string_ref()
						.map_err(|_| tg::error!("expected a string for the kind"))?;
					kind = Some(
						serde_json::from_value(serde_json::Value::String(value.clone()))
							.map_err(|error| tg::error!(!error, "failed to parse the kind"))?,
					);
				},
				"location" => {
					location = Some(parse_error_location(&value)?);
				},
				"message" => {
					let value = value
						.try_unwrap_string_ref()
						.map_err(|_| tg::error!("expected string for message"))?;
					message = Some(value.clone());
				},
				"source" => {
					source = Some(parse_error_source(&value)?);
				},
				"stack" => {
					let value = value
						.try_unwrap_array_ref()
						.map_err(|_| tg::error!("expected array for stack"))?;
					let stack_ = value
						.iter()
						.map(parse_error_location)
						.collect::<tg::Result<Vec<_>>>()?;
					stack = Some(stack_);
				},
				"values" => {
					let value = value
						.try_unwrap_map_ref()
						.map_err(|_| tg::error!("expected map for values"))?;
					for (key, value) in value {
						let value = value
							.try_unwrap_string_ref()
							.map_err(|_| tg::error!("expected string value in values"))?;
						values.insert(key.clone(), value.clone());
					}
				},
				_ => {
					return Err(tg::error!("unexpected field in error: {}", key));
				},
			}
		}
		let object = tg::error::Object {
			code,
			diagnostics,
			kind,
			location,
			message,
			source,
			stack,
			values,
		};
		Ok(tg::Error::with_object(object).into())
	})
	.parse_next(input)
}

fn parse_error_source(
	value: &tg::Value,
) -> tg::Result<tg::Referent<tg::Either<Box<tg::error::Object>, Box<tg::Error>>>> {
	let value = value
		.try_unwrap_object_ref()
		.map_err(|_| tg::error!("expected object for source"))?;
	let value = value
		.try_unwrap_error_ref()
		.map_err(|_| tg::error!("expected error object for source"))?;
	let node = if let Some(object) = value.state().object() {
		let object = object
			.try_unwrap_error_ref()
			.map_err(|_| tg::error!("expected error object for source"))?;
		tg::Either::Left(Box::new(object.as_ref().clone()))
	} else {
		tg::Either::Right(Box::new(value.clone()))
	};
	Ok(tg::Referent::with_node(node))
}

fn parse_error_location(value: &tg::Value) -> tg::Result<tg::error::Location> {
	let value = value
		.try_unwrap_map_ref()
		.map_err(|_| tg::error!("expected map for error location"))?;
	let mut file = None;
	let mut range = None;
	let mut symbol = None;
	for (key, value) in value {
		match key.as_str() {
			"file" => {
				file = Some(parse_error_file(value)?);
			},
			"range" => {
				range = Some(parse_range(value)?);
			},
			"symbol" => {
				let value = value
					.try_unwrap_string_ref()
					.map_err(|_| tg::error!("expected string for symbol"))?;
				symbol = Some(value.clone());
			},
			_ => {
				return Err(tg::error!("unexpected field in error location: {}", key));
			},
		}
	}
	let file = file.ok_or_else(|| tg::error!("missing file field"))?;
	let range = range.ok_or_else(|| tg::error!("missing range field"))?;
	Ok(tg::error::Location {
		symbol,
		file,
		range,
	})
}

fn parse_error_file(value: &tg::Value) -> tg::Result<tg::error::File> {
	let value = value
		.try_unwrap_map_ref()
		.map_err(|_| tg::error!("expected map for error file"))?;
	let mut kind = None;
	let mut value_ = None;
	for (key, value) in value {
		match key.as_str() {
			"kind" => {
				let value = value
					.try_unwrap_string_ref()
					.map_err(|_| tg::error!("expected string for kind"))?;
				kind = Some(value.clone());
			},
			"value" => {
				value_ = Some(value);
			},
			_ => {
				return Err(tg::error!("unexpected field in error file: {}", key));
			},
		}
	}
	let kind = kind.ok_or_else(|| tg::error!("missing kind field"))?;
	let value = value_.ok_or_else(|| tg::error!("missing value field"))?;
	match kind.as_str() {
		"internal" => {
			let value = value
				.try_unwrap_string_ref()
				.map_err(|_| tg::error!("expected string for internal error file value"))?;
			Ok(tg::error::File::Internal(PathBuf::from(value)))
		},
		"module" => Ok(tg::error::File::Module(parse_module(value)?)),
		_ => Err(tg::error!("unknown error file kind: {}", kind)),
	}
}

fn parse_diagnostic(value: &tg::Value) -> tg::Result<tg::Diagnostic> {
	let value = value
		.try_unwrap_map_ref()
		.map_err(|_| tg::error!("expected map for diagnostic"))?;
	let mut location = None;
	let mut message = None;
	let mut severity = None;
	for (key, value) in value {
		match key.as_str() {
			"location" => {
				location = Some(parse_location(value)?);
			},
			"message" => {
				let value = value
					.try_unwrap_string_ref()
					.map_err(|_| tg::error!("expected string for diagnostic message"))?;
				message = Some(value.clone());
			},
			"severity" => {
				let value = value
					.try_unwrap_string_ref()
					.map_err(|_| tg::error!("expected string for diagnostic severity"))?;
				severity = Some(
					value
						.parse()
						.map_err(|error| tg::error!(!error, "failed to parse severity"))?,
				);
			},
			_ => {
				return Err(tg::error!("unexpected field in diagnostic: {}", key));
			},
		}
	}
	let message = message.ok_or_else(|| tg::error!("missing message field"))?;
	let severity = severity.ok_or_else(|| tg::error!("missing severity field"))?;
	Ok(tg::Diagnostic {
		location,
		severity,
		message,
	})
}

fn parse_location(value: &tg::Value) -> tg::Result<tg::module::Location> {
	let value = value
		.try_unwrap_map_ref()
		.map_err(|_| tg::error!("expected map for location"))?;
	let mut module = None;
	let mut range = None;
	for (key, value) in value {
		match key.as_str() {
			"module" => {
				module = Some(parse_module(value)?);
			},
			"range" => {
				range = Some(parse_range(value)?);
			},
			_ => {
				return Err(tg::error!("unexpected field in location: {}", key));
			},
		}
	}
	let module = module.ok_or_else(|| tg::error!("missing module field"))?;
	let range = range.ok_or_else(|| tg::error!("missing range field"))?;
	Ok(tg::module::Location { module, range })
}

fn parse_range(value: &tg::Value) -> tg::Result<tg::Range> {
	let value = value
		.try_unwrap_map_ref()
		.map_err(|_| tg::error!("expected map for range"))?;
	let mut start = None;
	let mut end = None;
	for (key, value) in value {
		match key.as_str() {
			"start" => {
				start = Some(parse_position(value)?);
			},
			"end" => {
				end = Some(parse_position(value)?);
			},
			_ => {
				return Err(tg::error!("unexpected field in range: {}", key));
			},
		}
	}
	let start = start.ok_or_else(|| tg::error!("missing start field"))?;
	let end = end.ok_or_else(|| tg::error!("missing end field"))?;
	Ok(tg::Range { start, end })
}

fn parse_position(value: &tg::Value) -> tg::Result<tg::Position> {
	let value = value
		.try_unwrap_map_ref()
		.map_err(|_| tg::error!("expected map for position"))?;
	let mut line = None;
	let mut character = None;
	for (key, value) in value {
		match key.as_str() {
			"line" => {
				let value = value
					.try_unwrap_number_ref()
					.map_err(|_| tg::error!("expected number for line"))?;
				line = Some(
					value
						.to_u32()
						.ok_or_else(|| tg::error!("line must be a non-negative integer"))?,
				);
			},
			"character" => {
				let value = value
					.try_unwrap_number_ref()
					.map_err(|_| tg::error!("expected number for character"))?;
				character = Some(
					value
						.to_u32()
						.ok_or_else(|| tg::error!("character must be a non-negative integer"))?,
				);
			},
			_ => {
				return Err(tg::error!("unexpected field in position: {}", key));
			},
		}
	}
	let line = line.ok_or_else(|| tg::error!("missing line field"))?;
	let character = character.ok_or_else(|| tg::error!("missing character field"))?;
	Ok(tg::Position { line, character })
}

fn bytes(input: &mut Input) -> ModalResult<Bytes> {
	preceded(
		(
			"tg", whitespace, ".", whitespace, "bytes", whitespace, "(", whitespace,
		),
		cut_err(delimited(whitespace, string, (whitespace, ")"))),
	)
	.verify_map(|s| {
		data_encoding::BASE64
			.decode(s.as_bytes())
			.ok()
			.map(Bytes::from)
	})
	.parse_next(input)
}

fn mutation(input: &mut Input) -> ModalResult<tg::Mutation> {
	preceded(
		(
			"tg", whitespace, ".", whitespace, "mutation", whitespace, "(", whitespace,
		),
		cut_err(delimited(whitespace, mutation_inner, (whitespace, ")"))),
	)
	.parse_next(input)
}

fn mutation_inner(input: &mut Input) -> ModalResult<tg::Mutation> {
	delimited(
		("{", whitespace),
		cut_err(separated(
			0..,
			separated_pair(string, (whitespace, ":", whitespace), value),
			(whitespace, ",", whitespace),
		)),
		(whitespace, opt(","), whitespace, "}"),
	)
	.try_map(|entries: Vec<(String, tg::Value)>| {
		let mut kind = None;
		let mut value_field = None;
		let mut values_field = None;
		let mut separator = None;
		let mut template = None;
		for (key, value) in entries {
			match key.as_str() {
				"kind" => {
					let valu = value
						.try_unwrap_string_ref()
						.map_err(|_| tg::error!("expected string for kind"))?;
					kind = Some(valu.clone());
				},
				"value" => {
					value_field = Some(value);
				},
				"values" => {
					let value = value
						.try_unwrap_array_ref()
						.map_err(|_| tg::error!("expected array for values"))?;
					values_field = Some(value.clone());
				},
				"separator" => {
					let value = value
						.try_unwrap_string_ref()
						.map_err(|_| tg::error!("expected string for separator"))?;
					separator = Some(value.clone());
				},
				"template" => {
					let value = value
						.try_unwrap_template_ref()
						.map_err(|_| tg::error!("expected template for template"))?;
					template = Some(value.clone());
				},
				_ => {
					return Err(tg::error!("unexpected field in mutation: {}", key));
				},
			}
		}
		let kind = kind.ok_or_else(|| tg::error!("missing kind field"))?;
		match kind.as_str() {
			"unset" => Ok(tg::Mutation::Unset),
			"set" => {
				let value = value_field
					.ok_or_else(|| tg::error!("missing value field for set mutation"))?;
				Ok(tg::Mutation::Set {
					value: Box::new(value),
				})
			},
			"set_if_unset" => {
				let value = value_field
					.ok_or_else(|| tg::error!("missing value field for set_if_unset mutation"))?;
				Ok(tg::Mutation::SetIfUnset {
					value: Box::new(value),
				})
			},
			"prepend" => {
				let values = values_field
					.ok_or_else(|| tg::error!("missing values field for prepend mutation"))?;
				Ok(tg::Mutation::Prepend { values })
			},
			"append" => {
				let values = values_field
					.ok_or_else(|| tg::error!("missing values field for append mutation"))?;
				Ok(tg::Mutation::Append { values })
			},
			"prefix" => {
				let template = template
					.ok_or_else(|| tg::error!("missing template field for prefix mutation"))?;
				Ok(tg::Mutation::Prefix {
					separator,
					template,
				})
			},
			"suffix" => {
				let template = template
					.ok_or_else(|| tg::error!("missing template field for suffix mutation"))?;
				Ok(tg::Mutation::Suffix {
					separator,
					template,
				})
			},
			"merge" => {
				let value_field = value_field
					.ok_or_else(|| tg::error!("missing value field for merge mutation"))?;
				let value = value_field
					.try_unwrap_map_ref()
					.map_err(|_| tg::error!("expected map for value field in merge mutation"))?;
				Ok(tg::Mutation::Merge {
					value: value.clone(),
				})
			},
			_ => Err(tg::error!("unknown mutation kind: {}", kind)),
		}
	})
	.parse_next(input)
}

fn module(input: &mut Input) -> ModalResult<tg::Module> {
	preceded(
		(
			"tg", whitespace, ".", whitespace, "module", whitespace, "(", whitespace,
		),
		cut_err(delimited(
			whitespace,
			map.map(tg::Value::Map)
				.try_map(|value| parse_module(&value)),
			(whitespace, ")"),
		)),
	)
	.parse_next(input)
}

fn template(input: &mut Input) -> ModalResult<tg::Template> {
	preceded(
		(
			"tg", whitespace, ".", whitespace, "template", whitespace, "(", whitespace,
		),
		cut_err(delimited(whitespace, template_inner, (whitespace, ")"))),
	)
	.parse_next(input)
}

fn template_inner(input: &mut Input) -> ModalResult<tg::Template> {
	delimited(
		("[", whitespace),
		cut_err(separated(0.., value, (whitespace, ",", whitespace))),
		(whitespace, opt(","), whitespace, "]"),
	)
	.try_map(|values: Vec<tg::Value>| {
		let mut components = Vec::new();
		for value in values {
			if value.is_string() {
				let value = value
					.try_unwrap_string()
					.map_err(|_| tg::error!("expected string"))?;
				components.push(tg::template::Component::String(value));
			} else if value.is_object() {
				let value = value
					.try_unwrap_object()
					.map_err(|_| tg::error!("expected object"))?;
				let artifact = tg::Artifact::try_from(value)
					.map_err(|error| tg::error!(!error, "expected artifact object in template"))?;
				components.push(tg::template::Component::Artifact(artifact));
			} else if value.is_placeholder() {
				let value = value
					.try_unwrap_placeholder()
					.map_err(|_| tg::error!("expected placeholder"))?;
				components.push(tg::template::Component::Placeholder(value));
			} else if value.is_secret() {
				let value = value
					.try_unwrap_secret()
					.map_err(|_| tg::error!("expected secret"))?;
				components.push(tg::template::Component::Secret(value));
			} else {
				return Err(tg::error!(
					"template components must be strings, artifacts, placeholders, or secrets"
				));
			}
		}
		Ok(tg::Template { components })
	})
	.parse_next(input)
}

fn placeholder(input: &mut Input) -> ModalResult<tg::Placeholder> {
	preceded(
		(
			"tg",
			whitespace,
			".",
			whitespace,
			"placeholder",
			whitespace,
			"(",
			whitespace,
		),
		cut_err(delimited(
			whitespace,
			string.map(tg::Placeholder::new),
			(whitespace, ")"),
		)),
	)
	.parse_next(input)
}

fn secret(input: &mut Input) -> ModalResult<tg::Secret> {
	preceded(
		(
			"tg", whitespace, ".", whitespace, "secret", whitespace, "(", whitespace,
		),
		cut_err(delimited(
			whitespace,
			(
				string.try_map(|string| string.parse::<tg::secret::Selector>()),
				opt(preceded(
					(whitespace, ",", whitespace),
					string.try_map(|string| string.parse::<tg::Checksum>()),
				)),
			)
				.map(|(selector, checksum)| tg::Secret { checksum, selector }),
			(whitespace, opt(","), whitespace, ")"),
		)),
	)
	.parse_next(input)
}

fn graph_pointer(input: &mut Input) -> ModalResult<tg::graph::Pointer> {
	delimited(
		("{", whitespace),
		cut_err(separated(
			0..,
			separated_pair(string, (whitespace, ":", whitespace), value),
			(whitespace, ",", whitespace),
		)),
		(whitespace, opt(","), whitespace, "}"),
	)
	.try_map(|entries: Vec<(String, tg::Value)>| {
		let mut graph = None;
		let mut index = None;
		let mut kind = None;
		for (key, value) in entries {
			match key.as_str() {
				"graph" => {
					let value = value
						.try_unwrap_object_ref()
						.map_err(|_| tg::error!("expected object for graph"))?;
					let value = value
						.try_unwrap_graph_ref()
						.map_err(|_| tg::error!("expected graph object for graph field"))?;
					graph = Some(value.clone());
				},
				"index" => {
					let value = value
						.try_unwrap_number_ref()
						.map_err(|_| tg::error!("expected number for index"))?;
					let n = value
						.to_usize()
						.ok_or_else(|| tg::error!("index must be a non-negative integer"))?;
					index = Some(n);
				},
				"kind" => {
					let value = value
						.try_unwrap_string_ref()
						.map_err(|_| tg::error!("expected string for kind"))?
						.parse()
						.map_err(|_| tg::error!("invalid kind"))?;
					kind = Some(value);
				},
				_ => {
					return Err(tg::error!("unexpected field in graph pointer: {}", key));
				},
			}
		}
		let graph = graph.ok_or_else(|| tg::error!("missing graph field"))?;
		let index = index.ok_or_else(|| tg::error!("missing index field"))?;
		let kind = kind.ok_or_else(|| tg::error!("missing kind field"))?;
		Ok(tg::graph::Pointer { graph, index, kind })
	})
	.parse_next(input)
}

fn graph_edge_artifact(input: &mut Input) -> ModalResult<tg::graph::Edge<tg::Artifact>> {
	alt((
		number
			.verify_map(|index| {
				index
					.to_usize()
					.filter(|_| index >= 0.0 && index.fract() == 0.0)
			})
			.map(tg::graph::Edge::Index),
		graph_pointer.map(tg::graph::Edge::Pointer),
		value.verify_map(|value| {
			if let tg::Value::Object(value) = value {
				tg::Artifact::try_from(value)
					.ok()
					.map(tg::graph::Edge::Object)
			} else {
				None
			}
		}),
	))
	.parse_next(input)
}

fn graph_edge_directory(input: &mut Input) -> ModalResult<tg::graph::Edge<tg::Directory>> {
	alt((
		number
			.verify_map(|index| {
				index
					.to_usize()
					.filter(|_| index >= 0.0 && index.fract() == 0.0)
			})
			.map(tg::graph::Edge::Index),
		graph_pointer.map(tg::graph::Edge::Pointer),
		value.verify_map(|value| {
			if let tg::Value::Object(tg::Object::Directory(directory)) = value {
				Some(tg::graph::Edge::Object(directory))
			} else {
				None
			}
		}),
	))
	.parse_next(input)
}

fn parse_dependency(map: &tg::value::Map) -> tg::Result<tg::graph::Dependency> {
	let mut node = None;
	let mut options = tg::referent::Options::default();
	for (key, value) in map {
		match key.as_str() {
			"node" => {
				if !value.is_null() {
					let edge = match value {
						tg::Value::Number(index) if *index >= 0.0 && index.fract() == 0.0 => {
							let index = index
								.to_usize()
								.ok_or_else(|| tg::error!("invalid node index"))?;
							tg::graph::Edge::Index(index)
						},
						tg::Value::Map(map) => tg::graph::Edge::Pointer(parse_graph_pointer(map)?),
						tg::Value::Object(object) => tg::graph::Edge::Object(object.clone()),
						_ => return Err(tg::error!("expected a graph edge")),
					};
					node = Some(edge);
				}
			},
			"options" => {
				let value = value
					.try_unwrap_map_ref()
					.map_err(|_| tg::error!("expected map for options"))?;
				options = parse_referent_options(value)?;
			},
			_ => {
				return Err(tg::error!("unexpected field in referent: {}", key));
			},
		}
	}
	Ok(tg::graph::Dependency(tg::Referent { node, options }))
}

fn parse_referent_options(map: &tg::value::Map) -> tg::Result<tg::referent::Options> {
	let mut id = None;
	let mut location = None;
	let mut name = None;
	let mut path = None;
	let mut store = None;
	let mut tag = None;
	for (key, value) in map {
		match key.as_str() {
			"id" => {
				let value = value
					.try_unwrap_string_ref()
					.map_err(|_| tg::error!("expected string for id"))?;
				id = Some(
					value
						.parse()
						.map_err(|error| tg::error!(!error, "failed to parse id"))?,
				);
			},
			"location" => {
				let value = value
					.try_unwrap_string_ref()
					.map_err(|_| tg::error!("expected string for location"))?;
				location = Some(
					value
						.parse()
						.map_err(|error| tg::error!(!error, "failed to parse location"))?,
				);
			},
			"name" => {
				let value = value
					.try_unwrap_string_ref()
					.map_err(|_| tg::error!("expected string for name"))?;
				name = Some(value.clone());
			},
			"path" => {
				let value = value
					.try_unwrap_string_ref()
					.map_err(|_| tg::error!("expected string for path"))?;
				path = Some(PathBuf::from(value));
			},
			"store" => {
				let value = value
					.try_unwrap_string_ref()
					.map_err(|_| tg::error!("expected string for store"))?;
				store = Some(
					value
						.parse()
						.map_err(|error| tg::error!(!error, "failed to parse store"))?,
				);
			},
			"tag" => {
				let value = value
					.try_unwrap_string_ref()
					.map_err(|_| tg::error!("expected string for tag"))?;
				tag = Some(
					value
						.parse()
						.map_err(|error| tg::error!(!error, "failed to parse tag"))?,
				);
			},
			_ => {
				return Err(tg::error!("unexpected field in referent options: {}", key));
			},
		}
	}
	Ok(tg::referent::Options {
		id,
		location,
		name,
		path,
		store,
		tag,
		tokens: tg::authorization::Tokens::default(),
	})
}

fn parse_graph_node(map: &tg::value::Map) -> tg::Result<tg::graph::Node> {
	let mut kind = None;
	let mut entries = BTreeMap::new();
	let mut contents = None;
	let mut dependencies = BTreeMap::new();
	let mut executable = false;
	let mut module = None;
	let mut artifact = None;
	let mut path = None;
	for (key, value) in map {
		match key.as_str() {
			"kind" => {
				let s = value
					.try_unwrap_string_ref()
					.map_err(|_| tg::error!("expected string for kind"))?;
				kind = Some(s.clone());
			},
			"entries" => {
				let value = value
					.try_unwrap_map_ref()
					.map_err(|_| tg::error!("expected map for entries"))?;
				for (key, value) in value {
					let edge = parse_graph_edge_artifact(value)?;
					entries.insert(key.clone(), edge);
				}
			},
			"contents" => {
				let obj = value
					.try_unwrap_object_ref()
					.map_err(|_| tg::error!("expected object for contents"))?;
				let blob = obj
					.try_unwrap_blob_ref()
					.map_err(|_| tg::error!("expected blob object for contents"))?;
				contents = Some(blob.clone());
			},
			"dependencies" => {
				let value = value
					.try_unwrap_map_ref()
					.map_err(|_| tg::error!("expected map for dependencies"))?;
				for (key, value) in value {
					let reference = key
						.parse::<tg::Reference>()
						.map_err(|error| tg::error!(!error, "failed to parse reference"))?;
					let option = if value.is_null() {
						None
					} else {
						let value = value
							.try_unwrap_map_ref()
							.map_err(|_| tg::error!("expected map or null for dependency value"))?;
						Some(parse_dependency(value)?)
					};
					dependencies.insert(reference, option);
				}
			},
			"executable" => {
				let value = value
					.try_unwrap_bool_ref()
					.map_err(|_| tg::error!("expected bool for executable"))?;
				executable = *value;
			},
			"artifact" => {
				artifact = Some(parse_graph_edge_artifact(value)?);
			},
			"path" => {
				let value = value
					.try_unwrap_string_ref()
					.map_err(|_| tg::error!("expected string for path"))?;
				path = Some(PathBuf::from(value));
			},
			"module" => {
				let value = value
					.try_unwrap_string_ref()
					.map_err(|_| tg::error!("expected a string for module"))?
					.parse()
					.map_err(|_| tg::error!("expected a module kind"))?;
				module.replace(value);
			},
			_ => {
				return Err(tg::error!("unexpected field in graph node: {}", key));
			},
		}
	}
	let kind = kind.ok_or_else(|| tg::error!("missing kind field"))?;
	match kind.as_str() {
		"directory" => {
			let leaf = tg::graph::DirectoryLeaf { entries };
			Ok(tg::graph::Node::Directory(tg::graph::Directory::Leaf(leaf)))
		},
		"file" => {
			let contents =
				contents.ok_or_else(|| tg::error!("missing contents field for file node"))?;
			Ok(tg::graph::Node::File(tg::graph::File {
				contents,
				dependencies,
				executable,
				module,
			}))
		},
		"symlink" => Ok(tg::graph::Node::Symlink(tg::graph::Symlink {
			artifact,
			path,
		})),
		_ => Err(tg::error!("unknown graph node kind: {}", kind)),
	}
}

fn parse_graph_edge_artifact(value: &tg::Value) -> tg::Result<tg::graph::Edge<tg::Artifact>> {
	match value {
		tg::Value::Number(index) if *index >= 0.0 && index.fract() == 0.0 => {
			let index = index
				.to_usize()
				.ok_or_else(|| tg::error!("invalid node index"))?;
			Ok(tg::graph::Edge::Index(index))
		},
		tg::Value::Object(object) => {
			let artifact = tg::Artifact::try_from(object.clone())
				.map_err(|error| tg::error!(!error, "expected artifact object"))?;
			Ok(tg::graph::Edge::Object(artifact))
		},
		tg::Value::Map(map) => {
			let pointer = parse_graph_pointer(map)?;
			Ok(tg::graph::Edge::Pointer(pointer))
		},
		_ => Err(tg::error!("expected object or map for graph edge")),
	}
}

fn parse_graph_pointer(map: &tg::value::Map) -> tg::Result<tg::graph::Pointer> {
	let mut graph = None;
	let mut index = None;
	let mut kind = None;
	for (key, value) in map {
		match key.as_str() {
			"graph" => {
				let value = value
					.try_unwrap_object_ref()
					.map_err(|_| tg::error!("expected object for graph"))?;
				let value = value
					.try_unwrap_graph_ref()
					.map_err(|_| tg::error!("expected graph object for graph field"))?;
				graph = Some(value.clone());
			},
			"index" => {
				let value = value
					.try_unwrap_number_ref()
					.map_err(|_| tg::error!("expected number for index"))?;
				let n = value
					.to_usize()
					.ok_or_else(|| tg::error!("index must be a non-negative integer"))?;
				index = Some(n);
			},
			"kind" => {
				let value = value
					.try_unwrap_string_ref()
					.map_err(|_| tg::error!("expected string for kind"))?
					.parse()
					.map_err(|_| tg::error!("invalid kind"))?;
				kind = Some(value);
			},
			_ => {
				return Err(tg::error!("unexpected field in graph pointer: {}", key));
			},
		}
	}
	let graph = graph.ok_or_else(|| tg::error!("missing graph field"))?;
	let index = index.ok_or_else(|| tg::error!("missing index field"))?;
	let kind = kind.ok_or_else(|| tg::error!("missing kind field"))?;
	Ok(tg::graph::Pointer { graph, index, kind })
}

fn parse_executable(value: &tg::Value) -> tg::Result<tg::command::Executable> {
	match value {
		tg::Value::String(value) => {
			let path = PathBuf::from(value);
			Ok(tg::command::Executable {
				artifact: None,
				path: Some(path),
			})
		},
		tg::Value::Map(value) => {
			let mut artifact = None;
			let mut path = None;
			for (key, value) in value {
				match key.as_str() {
					"artifact" => {
						let value = value
							.try_unwrap_object_ref()
							.map_err(|_| tg::error!("expected object for artifact"))?;
						let value = tg::Artifact::try_from(value.clone()).map_err(|error| {
							tg::error!(!error, "expected artifact object for artifact field")
						})?;
						artifact = Some(value);
					},
					"path" => {
						let value = value
							.try_unwrap_string_ref()
							.map_err(|_| tg::error!("expected string for path"))?;
						path = Some(PathBuf::from(value));
					},
					_ => {
						return Err(tg::error!("unexpected field in executable: {}", key));
					},
				}
			}
			Ok(tg::command::Executable { artifact, path })
		},
		_ => Err(tg::error!("executable must be a string or map")),
	}
}

fn parse_command_arg(value: &tg::Value) -> tg::Result<tg::command::Value> {
	let map = value
		.try_unwrap_map_ref()
		.map_err(|_| tg::error!("expected a map for a command arg"))?;
	let kind = map
		.get("kind")
		.and_then(|value| value.try_unwrap_string_ref().ok())
		.ok_or_else(|| tg::error!("expected a string kind for a command arg"))?;
	let value = map
		.get("value")
		.ok_or_else(|| tg::error!("missing a value for a command arg"))?;
	match kind.as_str() {
		"string" => Ok(tg::command::Value::String(value.clone())),
		"value" => Ok(tg::command::Value::Value(value.clone())),
		_ => Err(tg::error!("invalid command arg kind")),
	}
}

fn parse_module(value: &tg::Value) -> tg::Result<tg::Module> {
	let map = value
		.try_unwrap_map_ref()
		.map_err(|_| tg::error!("expected map for module"))?;
	let mut kind = None;
	let mut referent = None;
	for (key, value) in map {
		match key.as_str() {
			"kind" => {
				let value = value
					.try_unwrap_string_ref()
					.map_err(|_| tg::error!("expected string for kind"))?;
				kind = Some(
					value
						.parse()
						.map_err(|error| tg::error!(!error, "failed to parse module kind"))?,
				);
			},
			"referent" => {
				let value = value
					.try_unwrap_map_ref()
					.map_err(|_| tg::error!("expected map for referent"))?;
				referent = Some(parse_module_referent(value)?);
			},
			_ => {
				return Err(tg::error!("unexpected field in module: {}", key));
			},
		}
	}
	let kind = kind.ok_or_else(|| tg::error!("missing kind field"))?;
	let referent = referent.ok_or_else(|| tg::error!("missing referent field"))?;
	Ok(tg::Module { kind, referent })
}

fn parse_module_referent(map: &tg::value::Map) -> tg::Result<tg::Referent<tg::module::Source>> {
	let mut node = None;
	let mut options = tg::referent::Options::default();
	for (key, value) in map {
		match key.as_str() {
			"node" => {
				node = Some(match value {
					tg::Value::Map(map) => {
						let pointer = parse_graph_pointer(map)?;
						let edge = tg::graph::Edge::Pointer(pointer);
						tg::module::Source::Edge(edge)
					},
					tg::Value::Object(object) => {
						let edge = tg::graph::Edge::Object(object.clone());
						tg::module::Source::Edge(edge)
					},
					tg::Value::String(value) => tg::module::Source::Path(PathBuf::from(value)),
					_ => {
						return Err(tg::error!("expected a map, object, or string for node"));
					},
				});
			},
			"options" => {
				let value = value
					.try_unwrap_map_ref()
					.map_err(|_| tg::error!("expected map for options"))?;
				options = parse_referent_options(value)?;
			},
			_ => {
				return Err(tg::error!("unexpected field in module referent: {}", key));
			},
		}
	}
	let node = node.ok_or_else(|| tg::error!("missing node field"))?;
	Ok(tg::Referent { node, options })
}

fn whitespace(input: &mut Input) -> ModalResult<()> {
	take_while(0.., [' ', '\t', '\r', '\n'])
		.parse_next(input)
		.map(|_| ())
}

#[cfg(test)]
mod tests {
	use {indoc::indoc, std::collections::BTreeMap};

	// The id parser parses a generated sandbox id and preserves its kind.
	#[test]
	fn parse_sandbox_id() {
		let id = crate::sandbox::Id::new();
		let string = id.to_string();
		let mut input = super::Input::new(&string);
		let value = super::id(&mut input).expect("failed to parse the sandbox id");
		assert_eq!(value.kind(), crate::id::Kind::Sandbox);
	}

	// The value parser preserves object tokens in bare object ids.
	#[test]
	fn parse_object_id_with_token() {
		let id = crate::object::Id::new(crate::object::Kind::File, &bytes::Bytes::new());
		let secret =
			crate::authorization::Secret::generate(0, crate::authorization::Algorithm::Blake3);
		let body = crate::authorization::Body {
			expires_at: 20,
			permissions: vec![crate::authorization::Permission::Object(
				crate::authorization::permission::object::Permission::Subtree,
			)],
			resource: id.clone().into(),
			root: None,
			subject: None,
			sync: None,
		};
		let token = crate::authorization::Token::sign(body, &secret).unwrap();
		let tgon = crate::Referent::with_node_and_local_tokens(id.clone(), Some(token.clone()))
			.to_string();

		let value = super::parse(&tgon).unwrap();
		let options = crate::value::print::Options {
			tokens: true,
			..Default::default()
		};
		assert_eq!(value.print(options), tgon);
		let object = value.try_unwrap_object().unwrap();

		assert_eq!(object.id(), id);
		assert_eq!(
			object.state().tokens().local_authorization(),
			std::slice::from_ref(&token)
		);
	}

	// The value parser preserves multiple per-location tokens in nested values.
	#[test]
	fn parse_object_ids_with_tokens() {
		let id = crate::object::Id::new(crate::object::Kind::File, &bytes::Bytes::new());
		let body = crate::authorization::Body {
			expires_at: i64::MAX,
			permissions: vec![crate::authorization::Permission::Object(
				crate::authorization::permission::object::Permission::Subtree,
			)],
			resource: id.clone().into(),
			root: None,
			subject: None,
			sync: None,
		};
		let local_key =
			crate::authorization::Secret::generate(0, crate::authorization::Algorithm::Blake3);
		let local_token = crate::authorization::Token::sign(body.clone(), &local_key).unwrap();
		let remote_key =
			crate::authorization::Secret::generate(0, crate::authorization::Algorithm::Blake3);
		let remote_token = crate::authorization::Token::sign(body, &remote_key).unwrap();
		let local = crate::Location::Local(crate::location::Local::default());
		let remote = crate::Location::Remote(crate::location::Remote {
			name: "production".into(),
			region: None,
		});
		let mut tokens = crate::authorization::Tokens::default();
		tokens.insert_authorization(local, local_token);
		tokens.insert_authorization(remote, remote_token);
		let referent = crate::Referent::with_node_and_tokens(id, tokens);
		let object = crate::Object::with_referent(referent);
		let value = crate::Value::Map(BTreeMap::from([
			(
				"array".into(),
				crate::Value::Array(vec![crate::Value::Object(object.clone())]),
			),
			("object".into(), crate::Value::Object(object)),
		]));
		let options = crate::value::print::Options {
			tokens: true,
			..Default::default()
		};
		let tgon = value.print(options);

		let parsed = super::parse(&tgon).unwrap();

		assert_eq!(parsed.to_data(), value.to_data());
	}

	// The value parser parses a large, realistic tgon document with nested mutations, templates, and placeholders.
	#[test]
	fn big_test() {
		let tgon = indoc!(
			r##"
		{
			"bootstrap": true,
			"command": {
				"host": "x86_64-linux"
			},
			"env": {
				"AR_x86_64_unknown_linux_musl":tg.mutation({
					"kind": "set",
					"value":tg.template([
						"ar"
					])
				}),
				"CC_x86_64_unknown_linux_musl":tg.mutation({
					"kind": "set",
					"value":tg.template([
						"cc"
					])
				}),
				"LD_x86_64_unknown_linux_musl":tg.mutation({
					"kind": "set",
					"value":tg.template([
						"ld"
					])
				}),
				"LIBRARY_PATH":tg.mutation({
					"kind": "prefix",
					"separator": ":",
					"template":tg.template([dir_013z883yx1kx09apy23dqtcaf86wsnqn2ja0fk8zwqwf9q7qxv3a80,
						"/lib"
					])
				}),
				"PATH":tg.mutation({
					"kind": "prefix",
					"separator": ":",
					"template":tg.template([dir_013z883yx1kx09apy23dqtcaf86wsnqn2ja0fk8zwqwf9q7qxv3a80,
						"/bin"
					])
				})
			},
			"network": false,
			"phases": {
				"build":tg.template([
					"# Create output directory.\nmkdir ",
					tg.placeholder("output")
				]),
				"install": null,
				"prepare": null
			}
		}
		"##
		);
		super::parse(tgon).expect("failed to parse tgon");
	}
}
