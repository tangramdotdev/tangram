use {
	rquickjs as qjs, tangram_client as tg,
	tangram_quickjs::{Deser, Deserialize as _, Serialize as _},
};

#[test]
fn concatenated_string_in_mutation() {
	let runtime = qjs::Runtime::new().unwrap();
	let context = qjs::Context::full(&runtime).unwrap();
	context.with(|ctx| {
		let value = ctx.eval::<qjs::Value, _>(r#"({
			kind: "mutation",
			value: {
				kind: "prefix",
				template: { components: [{ kind: "string", value: "first".repeat(1000) + "second".repeat(1000) }] },
				separator: ":"
			}
		})"#).unwrap();
		let Deser(value) = Deser::<tg::value::Data>::deserialize(&ctx, value).unwrap();
		let tg::value::Data::Mutation(tg::mutation::Data::Prefix { separator, template }) = value else {
			panic!("expected a prefix mutation");
		};
		assert_eq!(separator.as_deref(), Some(":"));
		let expected = "first".repeat(1000) + &"second".repeat(1000);
		assert_eq!(template.components, vec![tg::template::data::Component::String(expected)]);
	});
}

#[test]
fn concatenated_string_value() {
	let runtime = qjs::Runtime::new().unwrap();
	let context = qjs::Context::full(&runtime).unwrap();
	context.with(|ctx| {
		let value = ctx
			.eval::<qjs::Value, _>(r#""first".repeat(1000) + "second".repeat(1000)"#)
			.unwrap();
		let Deser(value) = Deser::<tg::value::Data>::deserialize(&ctx, value).unwrap();
		let expected = "first".repeat(1000) + &"second".repeat(1000);
		assert_eq!(value, tg::value::Data::String(expected));
	});
}

#[test]
fn null_in_array() {
	let runtime = qjs::Runtime::new().unwrap();
	let context = qjs::Context::full(&runtime).unwrap();
	context.with(|ctx| {
		let data = tg::value::Data::Array(vec![tg::value::Data::Null]);
		let value = Deser(&data).serialize(&ctx).unwrap();
		let item = value.as_array().unwrap().get::<qjs::Value>(0).unwrap();
		assert!(item.is_null());
		let Deser(decoded) = Deser::<tg::value::Data>::deserialize(&ctx, value).unwrap();
		assert_eq!(decoded, data);
	});
}
