use {
	ruff_python_ast::{Expr, Stmt},
	std::{
		cell::RefCell,
		collections::{BTreeMap, BTreeSet},
	},
	tangram_client::prelude::*,
};

/// The namespace that contains the input views of named types.
pub(super) const INPUTS: &str = "__tangram_inputs__";

/// The names that printed Python types use.
pub(super) struct Names {
	/// The name of the Tangram client module.
	pub(super) client: String,

	/// The names of the interface's definitions.
	pub(super) definitions: BTreeMap<String, String>,

	/// The names of the modules that import the modules that the interface imports.
	pub(super) imports: BTreeMap<String, String>,

	/// The names of the input views of the interface's definitions.
	pub(super) input_definitions: BTreeMap<String, String>,

	/// The names of the namespaces that contain the input views of the imported modules that have generated input views.
	pub(super) input_imports: BTreeMap<String, String>,

	/// The statements that define string literal aliases without escapes in forward annotations.
	pub(super) literals: RefCell<Vec<String>>,

	/// The prefix of the names of generated helpers.
	pub(super) prefix: String,

	/// The name of the typing module.
	pub(super) typing: String,
}

#[derive(Clone, Copy)]
pub(super) enum View {
	Input,
	Value,
}

/// Escape keywords without displacing an export that already has a valid Python name, and reject the names that Python reserves for the attributes of modules.
pub(super) fn binding(name: &str, exports: &BTreeSet<String>) -> tg::Result<String> {
	if name.len() > 4 && name.starts_with("__") && name.ends_with("__") {
		return Err(tg::error!(export = %name, "the export name is reserved by python"));
	}
	if is_identifier(name) {
		return Ok(name.to_owned());
	}
	let mut binding = format!("{name}_");
	if !is_identifier(&binding) {
		return Err(tg::error!(export = %name, "the export name is not a python identifier"));
	}
	while exports.contains(&binding) {
		binding.push('_');
	}
	Ok(binding)
}

pub(super) fn is_identifier(name: &str) -> bool {
	let assignment = format!("{name} = None");
	let Ok(parsed) = ruff_python_parser::parse_module(&assignment) else {
		return false;
	};
	matches!(parsed.syntax().body.as_slice(), [Stmt::Assign(assign)] if matches!(assign.targets.as_slice(), [Expr::Name(target)] if target.id.as_str() == name))
}

/// Print the type of an export as a Python type expression, giving an export that is not a value a type that carries the reason.
pub(super) fn export(export: &tg::interface::Export, names: &Names) -> String {
	let Some(type_) = &export.type_ else {
		let error = export
			.error
			.as_deref()
			.unwrap_or("the export is not a value");
		return non_value(error, names);
	};
	if let tg::interface::Type::Command { args, output } = type_ {
		return command(args, output, names, View::Input);
	}
	self::type_(type_, names, View::Value)
}

/// Collect the names that a type refers to in the interfaces of imported modules.
pub(super) fn references(type_: &tg::interface::Type, references: &mut BTreeSet<(String, String)>) {
	match type_ {
		tg::interface::Type::Array { item } => self::references(item, references),
		tg::interface::Type::Command { args, output } => {
			self::references(args, references);
			self::references(output, references);
		},
		tg::interface::Type::Map { value } => self::references(value, references),
		tg::interface::Type::Record { fields } => {
			for field in fields.values() {
				self::references(&field.type_, references);
			}
		},
		tg::interface::Type::Reference {
			import: Some(import),
			name,
		} if is_identifier(name) => {
			references.insert((import.clone(), name.clone()));
		},
		tg::interface::Type::Tuple { elements, rest } => {
			for element in elements {
				self::references(&element.type_, references);
			}
			if let Some(rest) = rest {
				self::references(rest, references);
			}
		},
		tg::interface::Type::Union { types } => {
			for type_ in types {
				self::references(type_, references);
			}
		},
		_ => (),
	}
}

/// Print the statement that binds one of the interface's named types in a view, defining a record as a typed dict with the definition's name.
pub(super) fn definition(
	name: &str,
	type_: &tg::interface::Type,
	names: &Names,
	view: View,
) -> String {
	let binding = match view {
		View::Input => &names.input_definitions[name],
		View::Value => &names.definitions[name],
	};
	if let tg::interface::Type::Record { fields } = type_ {
		return typed_dict(binding, name, fields, names, view);
	}
	format!("type {binding} = {}", self::type_(type_, names, view))
}

/// Print a type as a Python type expression.
pub(super) fn type_(type_: &tg::interface::Type, names: &Names, view: View) -> String {
	let client = &names.client;
	let typing = &names.typing;
	match type_ {
		tg::interface::Type::Array { item } => {
			format!("list[{}]", self::type_(item, names, View::Value))
		},
		tg::interface::Type::Artifact => format!("{client}.Artifact"),
		tg::interface::Type::Blob => format!("{client}.Blob"),
		tg::interface::Type::Boolean => "bool".to_owned(),
		tg::interface::Type::Bytes => "bytes".to_owned(),
		tg::interface::Type::Command { args, output } => command(args, output, names, View::Value),
		tg::interface::Type::Directory => format!("{client}.Directory"),
		tg::interface::Type::Error => format!("{client}.Error"),
		tg::interface::Type::File => format!("{client}.File"),
		tg::interface::Type::Graph => format!("{client}.Graph"),
		tg::interface::Type::Literal { value } => match value {
			tg::interface::Literal::Boolean(true) => format!("{typing}.Literal[True]"),
			tg::interface::Literal::Boolean(false) => format!("{typing}.Literal[False]"),
			tg::interface::Literal::Number(_) => "float".to_owned(),
			tg::interface::Literal::String(value) => {
				let literal = format!("{}_literal_{}", names.prefix, names.literals.borrow().len());
				let value = serde_json::to_string(value).unwrap();
				let statement = format!("type {literal} = {typing}.Literal[{value}]");
				names.literals.borrow_mut().push(statement);
				literal
			},
		},
		tg::interface::Type::Map { value } => {
			format!("dict[str, {}]", self::type_(value, names, View::Value))
		},
		tg::interface::Type::Module => format!("{client}.Module"),
		tg::interface::Type::Mutation => format!("{client}.Mutation"),
		tg::interface::Type::Null => "None".to_owned(),
		tg::interface::Type::Number => "float".to_owned(),
		tg::interface::Type::Object => format!("{client}.Object"),
		tg::interface::Type::Placeholder => format!("{client}.Placeholder"),
		// Widen a record without a name to a value, because Python has no inline record type.
		tg::interface::Type::Record { .. } | tg::interface::Type::Value => {
			format!("{client}.Value.Type")
		},
		// Refer to the input view of a definition through the namespace, so that diagnostics name the type as the source does.
		tg::interface::Type::Reference { import: None, name } => {
			match (view, names.definitions.get(name)) {
				(View::Input, Some(alias)) => format!("{INPUTS}.{alias}"),
				(View::Value, Some(alias)) => alias.clone(),
				(View::Input | View::Value, None) => format!("{client}.Value.Type"),
			}
		},
		tg::interface::Type::Reference {
			import: Some(import),
			name,
		} => names.imports.get(import).map_or_else(
			|| format!("{client}.Value.Type"),
			|module| match (view, names.input_imports.get(import)) {
				(View::Input, Some(inputs)) => format!("{inputs}.{name}"),
				(View::Input | View::Value, _) => format!("{module}_{name}"),
			},
		),
		tg::interface::Type::Secret => format!("{client}.Secret"),
		tg::interface::Type::String => "str".to_owned(),
		tg::interface::Type::Symlink => format!("{client}.Symlink"),
		tg::interface::Type::Template => format!("{client}.Template"),
		tg::interface::Type::Tuple { elements, rest } => {
			// Express optional elements as a union of the tuples that end at each optional element.
			let required = elements
				.iter()
				.take_while(|element| !element.optional)
				.count();
			let rest = rest
				.as_ref()
				.map(|rest| format!("*tuple[{}, ...]", self::type_(rest, names, view)));
			let mut tuples = Vec::new();
			for length in required..=elements.len() {
				let mut items = elements[..length]
					.iter()
					.map(|element| self::type_(&element.type_, names, view))
					.collect::<Vec<_>>();
				if length == elements.len()
					&& let Some(rest) = &rest
				{
					items.push(rest.clone());
				}
				let tuple = if items.is_empty() {
					"tuple[()]".to_owned()
				} else {
					format!("tuple[{}]", items.join(", "))
				};
				tuples.push(tuple);
			}
			tuples.join(" | ")
		},
		tg::interface::Type::Union { types } => {
			if types.is_empty() {
				return format!("{typing}.Never");
			}
			let types = types
				.iter()
				.map(|member| self::type_(member, names, view))
				.collect::<Vec<_>>();
			format!("({})", types.join(" | "))
		},
	}
}

/// Print a command, using input views only for the arguments of an exported command.
fn command(
	args: &tg::interface::Type,
	output: &tg::interface::Type,
	names: &Names,
	view: View,
) -> String {
	let client = &names.client;
	let typing = &names.typing;

	// Print the args of a command that takes any values as a tuple of any type, so that a command with typed args is assignable to it, because a tuple of values would accept only a command that takes any values.
	let args = match args {
		tg::interface::Type::Array { item }
			if !matches!(item.as_ref(), tg::interface::Type::Value) =>
		{
			format!("tuple[{}, ...]", self::type_(item, names, view))
		},
		tg::interface::Type::Tuple { elements, rest } => {
			args_tuple(elements, rest.as_deref(), names, view)
		},
		_ => format!("tuple[{typing}.Any, ...]"),
	};
	let output = self::type_(output, names, View::Value);
	format!("{client}.Command[{args}, {output}]")
}

/// Print the type of something that is not a value, which carries the reason.
fn non_value(reason: &str, names: &Names) -> String {
	let client = &names.client;
	let typing = &names.typing;

	// Replace the characters that a string annotation cannot contain without an escape sequence.
	let reason = reason
		.chars()
		.map(|character| match character {
			'"' | '\'' => '`',
			'\\' => '/',
			character if character.is_control() => ' ',
			character => character,
		})
		.collect::<String>();

	format!("{client}.NonValue[{typing}.Literal['{reason}']]")
}

/// Print the statement that binds a closed typed dict with a definition's name, so that diagnostics name the type as the source does, and whose field types are forward references because the functional syntax evaluates its fields.
fn typed_dict(
	binding: &str,
	name: &str,
	fields: &BTreeMap<String, tg::interface::Field>,
	names: &Names,
	view: View,
) -> String {
	let typing = &names.typing;
	let fields = fields
		.iter()
		.map(|(name, field)| {
			let name = serde_json::to_string(name).unwrap();
			let type_ = self::type_(&field.type_, names, view);
			let type_ = match view {
				View::Input => format!("{typing}.ReadOnly[{type_}]"),
				View::Value => type_,
			};
			let type_ = if field.optional {
				format!("{typing}.NotRequired[{type_}]")
			} else {
				type_
			};
			let type_ = serde_json::to_string(&type_).unwrap();
			format!("{name}: {type_}")
		})
		.collect::<Vec<_>>()
		.join(", ");
	let quoted = serde_json::to_string(name).unwrap();
	format!("{binding} = {typing}.TypedDict({quoted}, {{{fields}}}, closed=True)")
}

/// Print the args of a command as a single tuple type, which a command's typed build method can bind to its parameters, by widening optional elements to a variadic tail.
fn args_tuple(
	elements: &[tg::interface::Element],
	rest: Option<&tg::interface::Type>,
	names: &Names,
	view: View,
) -> String {
	let required = elements
		.iter()
		.take_while(|element| !element.optional)
		.count();
	let mut items = elements[..required]
		.iter()
		.map(|element| self::type_(&element.type_, names, view))
		.collect::<Vec<_>>();
	let mut tail = elements[required..]
		.iter()
		.map(|element| self::type_(&element.type_, names, view))
		.collect::<Vec<_>>();
	if let Some(rest) = rest {
		tail.push(self::type_(rest, names, view));
	}
	tail.dedup();
	match tail.as_slice() {
		[] => (),
		[item] => items.push(format!("*tuple[{item}, ...]")),
		_ => items.push(format!("*tuple[{}, ...]", tail.join(" | "))),
	}
	if items.is_empty() {
		"tuple[()]".to_owned()
	} else {
		format!("tuple[{}]", items.join(", "))
	}
}
