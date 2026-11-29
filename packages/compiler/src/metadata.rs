#[cfg(not(feature = "javascript"))]
use tangram_client::prelude::*;
#[cfg(feature = "javascript")]
use {
	oxc::ast::ast::{
		ArrayExpressionElement, Declaration, Expression, ObjectPropertyKind, PropertyKey, Statement,
	},
	tangram_client::prelude::*,
};

#[cfg(feature = "javascript")]
pub fn metadata(text: &str) -> tg::Result<Option<serde_json::Map<String, serde_json::Value>>> {
	let allocator = oxc::allocator::Allocator::default();
	let source_type = oxc::span::SourceType::ts();
	let output = oxc::parser::Parser::new(&allocator, text, source_type).parse();

	if !output.diagnostics.is_empty() {
		let messages: Vec<_> = output.diagnostics.iter().map(ToString::to_string).collect();
		return Err(tg::error!(
			"failed to parse module: {}",
			messages.join(", ")
		));
	}

	for statement in &output.program.body {
		let Statement::ExportDeclaration(export) = statement else {
			continue;
		};

		let Declaration::VariableDeclaration(var_decl) = &export.declaration else {
			continue;
		};

		for declarator in &var_decl.declarations {
			let oxc::ast::ast::BindingPattern::BindingIdentifier(ident) = &declarator.id else {
				continue;
			};

			if ident.name.as_str() != "metadata" {
				continue;
			}

			let Some(init) = &declarator.init else {
				return Err(tg::error!("metadata export has no initializer"));
			};

			let value = expression_to_json(init)?;

			let serde_json::Value::Object(map) = value else {
				return Err(tg::error!("expected metadata to be an object"));
			};

			return Ok(Some(map));
		}
	}

	Ok(None)
}

#[cfg(not(feature = "javascript"))]
pub fn metadata(_text: &str) -> tg::Result<Option<serde_json::Map<String, serde_json::Value>>> {
	Err(tg::error!("the javascript feature is not enabled"))
}

#[cfg(feature = "python")]
pub fn python(text: &str) -> tg::Result<Option<serde_json::Map<String, serde_json::Value>>> {
	use ruff_python_ast::{Expr, Stmt};

	// Parse the module.
	let parsed = ruff_python_parser::parse_module(text)
		.map_err(|source| tg::error!(!source, "failed to parse the python module"))?;

	// Find the module level assignment to metadata, with or without an annotation.
	for statement in &parsed.syntax().body {
		let (target, value) = match statement {
			Stmt::Assign(assign) => {
				let [target] = assign.targets.as_slice() else {
					continue;
				};
				(target, Some(assign.value.as_ref()))
			},
			Stmt::AnnAssign(assign) => (assign.target.as_ref(), assign.value.as_deref()),
			_ => continue,
		};
		let Expr::Name(name) = target else {
			continue;
		};
		if name.id.as_str() != "metadata" {
			continue;
		}
		let Some(value) = value else {
			return Err(tg::error!("the metadata assignment has no value"));
		};
		let value = python_expression_to_json(value)?;
		let serde_json::Value::Object(map) = value else {
			return Err(tg::error!("expected metadata to be a dict"));
		};
		return Ok(Some(map));
	}

	Ok(None)
}

#[cfg(not(feature = "python"))]
pub fn python(_text: &str) -> tg::Result<Option<serde_json::Map<String, serde_json::Value>>> {
	Err(tg::error!("the python feature is not enabled"))
}

#[cfg(feature = "javascript")]
fn expression_to_json(expr: &Expression) -> tg::Result<serde_json::Value> {
	match expr {
		Expression::StringLiteral(lit) => {
			let value = lit
				.value
				.as_str()
				.ok_or_else(|| tg::error!("invalid string literal in metadata"))?;
			Ok(serde_json::Value::String(value.to_owned()))
		},

		Expression::NumericLiteral(lit) => {
			let number = serde_json::Number::from_f64(lit.value)
				.ok_or_else(|| tg::error!("invalid numeric literal"))?;
			Ok(serde_json::Value::Number(number))
		},

		Expression::BooleanLiteral(lit) => Ok(serde_json::Value::Bool(lit.value)),

		Expression::NullLiteral(_) => Ok(serde_json::Value::Null),

		Expression::ArrayExpression(arr) => {
			let mut values = Vec::new();
			for element in &arr.elements {
				match element {
					ArrayExpressionElement::SpreadElement(_) => {
						return Err(tg::error!(
							"spread elements are not supported in metadata arrays"
						));
					},
					ArrayExpressionElement::Elision(_) => {
						values.push(serde_json::Value::Null);
					},
					_ => {
						let expr = element.to_expression();
						values.push(expression_to_json(expr)?);
					},
				}
			}
			Ok(serde_json::Value::Array(values))
		},

		Expression::ObjectExpression(obj) => {
			let mut map = serde_json::Map::new();
			for property in &obj.properties {
				match property {
					ObjectPropertyKind::MethodProperty(_) => {
						return Err(tg::error!(
							"method properties are not supported in metadata objects"
						));
					},
					ObjectPropertyKind::SpreadProperty(_) => {
						return Err(tg::error!(
							"spread properties are not supported in metadata objects"
						));
					},
					ObjectPropertyKind::ObjectProperty(prop) => {
						// Get the key.
						let key = match &prop.key {
							PropertyKey::StaticIdentifier(ident) => ident.name.to_string(),
							PropertyKey::StringLiteral(lit) => lit
								.value
								.as_str()
								.ok_or_else(|| tg::error!("invalid property key in metadata"))?
								.to_owned(),
							PropertyKey::NumericLiteral(lit) => lit.value.to_string(),
							_ => {
								return Err(tg::error!(
									"computed property keys are not supported in metadata"
								));
							},
						};

						// Get the value.
						let value = expression_to_json(&prop.value)?;
						map.insert(key, value);
					},
				}
			}
			Ok(serde_json::Value::Object(map))
		},

		Expression::UnaryExpression(unary) => {
			if unary.operator == oxc::ast::ast::UnaryOperator::UnaryNegation
				&& let Expression::NumericLiteral(lit) = &unary.argument
			{
				let number = serde_json::Number::from_f64(-lit.value)
					.ok_or_else(|| tg::error!("invalid numeric literal"))?;
				return Ok(serde_json::Value::Number(number));
			}
			Err(tg::error!(
				"only negative number unary expressions are supported in metadata"
			))
		},

		Expression::TemplateLiteral(template) => {
			if !template.expressions.is_empty() {
				return Err(tg::error!(
					"template literals with expressions are not supported in metadata"
				));
			}
			let value = template
				.quasis
				.first()
				.map_or_default(|quasi| quasi.value.raw.to_string());
			Ok(serde_json::Value::String(value))
		},

		Expression::ParenthesizedExpression(paren) => expression_to_json(&paren.expression),

		Expression::TSAsExpression(as_expr) => expression_to_json(&as_expr.expression),

		Expression::TSSatisfiesExpression(satisfies) => expression_to_json(&satisfies.expression),

		_ => Err(tg::error!(
			"only literal values are supported in metadata exports"
		)),
	}
}

#[cfg(feature = "python")]
fn python_expression_to_json(expr: &ruff_python_ast::Expr) -> tg::Result<serde_json::Value> {
	use ruff_python_ast::Expr;
	match expr {
		Expr::BooleanLiteral(literal) => Ok(serde_json::Value::Bool(literal.value)),

		Expr::Dict(dict) => {
			let mut map = serde_json::Map::new();
			for item in &dict.items {
				let Some(Expr::StringLiteral(key)) = &item.key else {
					return Err(tg::error!(
						"only string literal keys are supported in metadata dicts"
					));
				};
				let value = python_expression_to_json(&item.value)?;
				map.insert(key.value.to_str().to_owned(), value);
			}
			Ok(serde_json::Value::Object(map))
		},

		Expr::List(list) => {
			let values = list
				.elts
				.iter()
				.map(python_expression_to_json)
				.collect::<tg::Result<_>>()?;
			Ok(serde_json::Value::Array(values))
		},

		Expr::NoneLiteral(_) => Ok(serde_json::Value::Null),

		Expr::NumberLiteral(literal) => python_number_to_json(&literal.value, false),

		Expr::StringLiteral(literal) => {
			Ok(serde_json::Value::String(literal.value.to_str().to_owned()))
		},

		Expr::UnaryOp(unary)
			if unary.op == ruff_python_ast::UnaryOp::USub
				&& let Expr::NumberLiteral(literal) = unary.operand.as_ref() =>
		{
			python_number_to_json(&literal.value, true)
		},

		_ => Err(tg::error!(
			"only string, number, bool, None, list, and dict literals are supported in metadata"
		)),
	}
}

#[cfg(feature = "python")]
fn python_number_to_json(
	number: &ruff_python_ast::Number,
	negative: bool,
) -> tg::Result<serde_json::Value> {
	match number {
		ruff_python_ast::Number::Complex { .. } => {
			Err(tg::error!("complex numbers are not supported in metadata"))
		},
		ruff_python_ast::Number::Float(value) => {
			let value = if negative { -value } else { *value };
			let number = serde_json::Number::from_f64(value)
				.ok_or_else(|| tg::error!("invalid float literal in metadata"))?;
			Ok(serde_json::Value::Number(number))
		},
		ruff_python_ast::Number::Int(value) => {
			let value = value
				.as_i64()
				.and_then(|value| {
					if negative {
						value.checked_neg()
					} else {
						Some(value)
					}
				})
				.ok_or_else(|| {
					tg::error!("the integer literal in metadata does not fit a JSON number")
				})?;
			Ok(serde_json::Value::Number(value.into()))
		},
	}
}

#[cfg(all(test, feature = "python"))]
mod python_tests {
	use {super::*, indoc::indoc};

	// A metadata assignment with an annotation is parsed into the corresponding map entries.
	#[test]
	fn test_annotated_metadata() {
		let text = indoc!(
			r#"
				import std

				metadata: std.Metadata = {
					"builds": {"exports": ["default", "build"], "public": True},
					"name": "less",
					"tag": "less/710",
				}
			"#
		);
		let result = python(text).unwrap().unwrap();
		assert_eq!(result.get("tag").unwrap(), "less/710");
		assert_eq!(result.get("name").unwrap(), "less");
		assert_eq!(
			result.get("builds").unwrap(),
			&serde_json::json!({ "exports": ["default", "build"], "public": true }),
		);
	}

	// A metadata assignment without an annotation is parsed.
	#[test]
	fn test_metadata() {
		let text = r#"metadata = {"tag": "foo/1.0.0"}"#;
		let result = python(text).unwrap().unwrap();
		assert_eq!(result.get("tag").unwrap(), "foo/1.0.0");
	}

	// A module without a metadata assignment has no metadata.
	#[test]
	fn test_no_metadata() {
		let text = "def build():\n    pass\n";
		assert!(python(text).unwrap().is_none());
	}

	// None and number literals in metadata are parsed into JSON null and numbers.
	#[test]
	fn test_none_and_number_metadata() {
		let text = r#"metadata = {"none": None, "int": 42, "float": 1.5, "negative": -3, "negative_float": -2.5}"#;
		let result = python(text).unwrap().unwrap();
		assert_eq!(result.get("none").unwrap(), &serde_json::Value::Null);
		assert_eq!(result.get("int").unwrap(), &serde_json::json!(42));
		assert_eq!(result.get("float").unwrap(), &serde_json::json!(1.5));
		assert_eq!(result.get("negative").unwrap(), &serde_json::json!(-3));
		assert_eq!(
			result.get("negative_float").unwrap(),
			&serde_json::json!(-2.5)
		);
	}

	// An integer literal that does not fit a JSON number is rejected.
	#[test]
	fn test_large_integer_metadata() {
		let text = r#"metadata = {"int": 100000000000000000000000}"#;
		assert!(python(text).is_err());
	}

	// A metadata value that is not a literal is rejected.
	#[test]
	fn test_non_literal_metadata() {
		let text = r#"metadata = {"tag": "foo/" + version}"#;
		assert!(python(text).is_err());
	}
}

#[cfg(all(test, feature = "javascript"))]
mod tests {
	use {super::*, indoc::indoc};

	// A metadata export consisting of string fields is parsed into the corresponding map entries.
	#[test]
	fn test_simple_metadata() {
		let text = indoc!(
			r#"
				export let metadata = {
					tag: "foo/bar",
					version: "1.0.0",
				};
			"#
		);
		let result = metadata(text).unwrap().unwrap();
		assert_eq!(result.get("tag").unwrap(), "foo/bar");
		assert_eq!(result.get("version").unwrap(), "1.0.0");
	}

	// Positive and negated numeric literals in metadata are parsed into JSON numbers.
	#[test]
	#[allow(clippy::float_cmp)]
	fn test_metadata_with_numbers() {
		let text = indoc!(
			r#"
				export let metadata = {
					tag: "test",
					count: 42,
					negative: -10,
				};
			"#
		);
		let result = metadata(text).unwrap().unwrap();
		assert_eq!(result.get("tag").unwrap(), "test");
		assert_eq!(result.get("count").unwrap().as_f64().unwrap(), 42.0);
		assert_eq!(result.get("negative").unwrap().as_f64().unwrap(), -10.0);
	}

	// An array literal in metadata is parsed into a JSON array with the correct elements.
	#[test]
	fn test_metadata_with_array() {
		let text = indoc!(
			r#"
				export let metadata = {
					tag: "test",
					items: ["a", "b", "c"],
				};
			"#
		);
		let result = metadata(text).unwrap().unwrap();
		let items = result.get("items").unwrap().as_array().unwrap();
		assert_eq!(items.len(), 3);
		assert_eq!(items[0], "a");
	}

	// A nested object literal in metadata is parsed into a nested JSON object.
	#[test]
	fn test_metadata_with_nested_object() {
		let text = indoc!(
			r#"
				export let metadata = {
					tag: "test",
					nested: {
						foo: "bar",
					},
				};
			"#
		);
		let result = metadata(text).unwrap().unwrap();
		let nested = result.get("nested").unwrap().as_object().unwrap();
		assert_eq!(nested.get("foo").unwrap(), "bar");
	}

	// Boolean and null literals in metadata are parsed into the corresponding JSON values.
	#[test]
	fn test_metadata_with_booleans_and_null() {
		let text = indoc!(
			r#"
				export let metadata = {
					tag: "test",
					enabled: true,
					disabled: false,
					nothing: null,
				};
			"#
		);
		let result = metadata(text).unwrap().unwrap();
		assert_eq!(result.get("enabled").unwrap(), true);
		assert_eq!(result.get("disabled").unwrap(), false);
		assert!(result.get("nothing").unwrap().is_null());
	}

	// A module without a metadata export yields None.
	#[test]
	fn test_no_metadata() {
		let text = indoc!(
			r#"
				export let other = { foo: "bar" };
			"#
		);
		let result = metadata(text).unwrap();
		assert!(result.is_none());
	}

	// A metadata object wrapped in a TypeScript "as const" assertion is parsed by unwrapping the assertion.
	#[test]
	fn test_metadata_with_type_assertion() {
		let text = indoc!(
			r#"
				export let metadata = {
					tag: "test",
				} as const;
			"#
		);
		let result = metadata(text).unwrap().unwrap();
		assert_eq!(result.get("tag").unwrap(), "test");
	}

	// A metadata export declared with const, rather than let, is parsed.
	#[test]
	fn test_metadata_const_declaration() {
		let text = indoc!(
			r#"
				export const metadata = {
					tag: "test/package",
				};
			"#
		);
		let result = metadata(text).unwrap().unwrap();
		assert_eq!(result.get("tag").unwrap(), "test/package");
	}

	// A metadata export initialized with a function call is rejected with an error.
	#[test]
	fn test_metadata_function_call_error() {
		let text = indoc!(
			r"
				export let metadata = getMetadata();
			"
		);
		let result = metadata(text);
		assert!(result.is_err());
	}

	// A metadata object using shorthand property syntax, whose value is an identifier rather than a literal, is rejected with an error.
	#[test]
	fn test_metadata_identifier_error() {
		let text = indoc!(
			r#"
				let tag = "foo";
				export let metadata = { tag };
			"#
		);
		let result = metadata(text);
		assert!(result.is_err());
	}

	// A metadata export whose value is not an object is rejected with an error.
	#[test]
	fn test_metadata_not_object_error() {
		let text = indoc!(
			r#"
				export let metadata = "just a string";
			"#
		);
		let result = metadata(text);
		assert!(result.is_err());
	}

	// A metadata field whose value is a template literal without expressions is parsed into the literal string.
	#[test]
	fn test_template_literal() {
		let text = indoc!(
			r"
				export let metadata = {
					tag: `simple`,
				};
			"
		);
		let result = metadata(text).unwrap().unwrap();
		assert_eq!(result.get("tag").unwrap(), "simple");
	}
}
