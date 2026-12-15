use {super::super::Index, tangram_client::prelude::*};

fn put_checkout_arg(
	id: &tg::artifact::Id,
	put: [u8; 16],
	touched_at: i64,
) -> tangram_index::checkout::put::Arg {
	tangram_index::checkout::put::Arg {
		dependencies: Vec::new(),
		id: id.clone().into(),
		put,
		replace: false,
		tokens: tg::authorization::Tokens::default(),
		touched_at,
	}
}

async fn put_checkout(index: &Index, arg: tangram_index::checkout::put::Arg) {
	let arg = tangram_index::write::Arg {
		writes: vec![tangram_index::Write::PutCheckout(Box::new(arg))],
	};
	index.write(arg).await.unwrap().unwrap();
}

/// Check that the checkout record keeps the larger token and touch time when the puts are applied in the given order.
async fn check_put_keeps_the_larger_token(index: &Index, order: [usize; 2]) {
	let id: tg::artifact::Id = tg::file::Id::new(b"file").into();
	let args = [
		put_checkout_arg(&id, [1; 16], 20),
		put_checkout_arg(&id, [2; 16], 10),
	];
	for position in order {
		put_checkout(index, args[position].clone()).await;
	}
	let checkout = index
		.try_get_checkouts(&[id.clone().into()])
		.await
		.unwrap()
		.pop()
		.unwrap()
		.unwrap();
	assert_eq!(checkout.put, [2; 16]);
	assert_eq!(checkout.touched_at, 20);
}

#[tokio::test]
async fn put_keeps_the_larger_token_in_order() {
	let Some(options) = super::process::options() else {
		return;
	};
	super::run(&options, async |index| {
		check_put_keeps_the_larger_token(index, [0, 1]).await;
	})
	.await;
}

#[tokio::test]
async fn put_keeps_the_larger_token_in_reverse_order() {
	let Some(options) = super::process::options() else {
		return;
	};
	super::run(&options, async |index| {
		check_put_keeps_the_larger_token(index, [1, 0]).await;
	})
	.await;
}

#[tokio::test]
async fn checkout_tokens_merge_expire_and_follow_deletion() {
	let Some(options) = super::process::options() else {
		return;
	};
	super::run(&options, async |index| {
		let artifact: tg::artifact::Id = tg::file::Id::new(b"checkout").into();
		let id = tg::Id::from(artifact.clone());
		let secret = tg::authorization::Secret::generate(0, tg::authorization::Algorithm::Blake3);
		for (name, expires_at) in [(b"a", 11), (b"b", 21), (b"c", i64::MAX)] {
			let body = tg::authorization::Body {
				expires_at,
				permissions: vec![tg::authorization::Permission::Object(
					tg::authorization::permission::object::Permission::Subtree,
				)],
				resource: tg::directory::Id::new(name).into(),
				root: None,
				subject: None,
				sync: None,
			};
			let token = tg::authorization::Token::sign(body, &secret).unwrap();
			let mut arg = put_checkout_arg(&artifact, [1; 16], 10);
			arg.tokens.insert_local_authorization(token);
			put_checkout(index, arg).await;
		}

		// Check that reads filter expired tokens before cleaning and that cleaning reschedules the next expiration.
		for (now, count) in [(11, 3), (12, 2), (22, 1)] {
			let tokens = index.get_checkout_tokens(&id, now).await.unwrap();
			assert_eq!(tokens.local_authorization().len(), count);
			let arg = tangram_index::clean::Arg {
				batch_size: 100,
				max_object_touched_at: 0,
				max_process_touched_at: 0,
				max_sandbox_touched_at: 0,
				now,
				partition_end: 1,
				partition_start: 0,
				time_to_touch: std::time::Duration::ZERO,
				usage: None,
			};
			index.clean(arg).await.unwrap();
			let tokens = index.get_checkout_tokens(&id, 10).await.unwrap();
			assert_eq!(tokens.local_authorization().len(), count);
		}

		// Delete the checkout and its permanent token.
		let delete = tangram_index::checkout::delete::Arg { id: id.clone() };
		let arg = tangram_index::write::Arg {
			writes: vec![tangram_index::Write::DeleteCheckout(Box::new(delete))],
		};
		index.write(arg).await.unwrap().unwrap();
		assert!(index.get_checkout_tokens(&id, 10).await.unwrap().is_empty());
	})
	.await;
}
