use super::*;

#[test]
fn each_parent_must_grant_the_requested_field() {
	let id = tg::process::Id::new().into();
	let command = token(&id, Permission::Process(Field::NodeCommandObjects), 100);
	let output = token(&id, Permission::Process(Field::NodeOutputObjects), 100);
	let object = tg::Id::from(tg::object::Id::new(
		tg::object::Kind::Directory,
		&"directory".into(),
	));
	let child = token(
		&object,
		Permission::Object(tg::authorization::permission::object::Permission::Subtree),
		100,
	);
	assert!(permits(
		&command,
		Field::NodeCommandObjects,
		&object,
		&child
	));
	assert!(!permits(
		&command,
		Field::NodeOutputObjects,
		&object,
		&child
	));
	assert!(permits(&output, Field::NodeOutputObjects, &object, &child));
	assert!(!permits(
		&output,
		Field::NodeCommandObjects,
		&object,
		&child
	));

	// Keep a miss for an expired grant or one that would outlive the parent.
	let mut value = Value::default();
	let field = Field::NodeOutputObjects;
	cache_grant(&mut value, &output, field, &object, &child, 101);
	assert_eq!(value.children[&field][&object], Vec::<Token>::new());
	let short = token(&id, Permission::Process(field), 99);
	cache_grant(&mut value, &short, field, &object, &child, 50);
	assert_eq!(value.children[&field][&object], Vec::<Token>::new());
	cache_grant(&mut value, &output, field, &object, &child, 50);
	assert_eq!(value.children[&field][&object], [child]);
}

#[test]
fn subtree_access_does_not_grant_parent_access() {
	let id = tg::process::Id::new().into();
	let child = tg::process::Id::new().into();
	let subtree = token(&id, Permission::Process(Field::Subtree), 100);
	let parent = token(&id, Permission::Process(Field::Parent), 100);
	let grant = token(&child, Permission::Process(Field::Parent), 100);
	assert!(!permits(&subtree, Field::Subtree, &child, &grant));
	assert!(permits(&parent, Field::Subtree, &child, &grant));
}

fn token(id: &tg::Id, permission: Permission, expires_at: i64) -> Token {
	let body = tg::authorization::Body {
		expires_at,
		permissions: vec![permission],
		resource: id.clone(),
		root: None,
		subject: None,
		sync: None,
	};
	let secret = tg::authorization::Secret::generate(0, tg::authorization::Algorithm::Blake3);
	Token::sign(body, &secret).unwrap()
}
