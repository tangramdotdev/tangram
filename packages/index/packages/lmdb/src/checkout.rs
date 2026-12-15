use {crate::Index, std::time::Duration, tangram_client::prelude::*};

mod get;
mod key;
mod put;
mod tokens;
mod touch;

pub(super) use key::Key;

impl Index {
	pub async fn get_checkout_tokens(
		&self,
		id: &tg::Id,
		now: i64,
	) -> tg::Result<tg::authorization::Tokens> {
		let request = tangram_index::read::Request::GetCheckoutTokens {
			id: id.clone(),
			now,
		};
		let response = self.send_read_request(request).await?;
		let tangram_index::read::Response::GetCheckoutTokens(output) = response else {
			return Err(tg::error!("unexpected read response"));
		};
		Ok(output)
	}

	pub async fn try_get_checkouts(
		&self,
		ids: &[tg::Id],
	) -> tg::Result<Vec<Option<tangram_index::checkout::Checkout>>> {
		if ids.is_empty() {
			return Ok(vec![]);
		}
		let request = tangram_index::read::Request::TryGetCheckouts {
			ids: ids.to_owned(),
		};
		let response = self.send_read_request(request).await?;
		let tangram_index::read::Response::TryGetCheckouts(output) = response else {
			return Err(tg::error!("unexpected read response"));
		};

		Ok(output)
	}

	pub async fn touch_checkouts(
		&self,
		ids: &[tg::Id],
		touched_at: i64,
		time_to_touch: Duration,
	) -> tg::Result<Vec<Option<tangram_index::checkout::Checkout>>> {
		if ids.is_empty() {
			return Ok(vec![]);
		}
		let arg = tangram_index::checkout::touch::Arg {
			ids: ids.to_vec(),
			time_to_touch,
			touched_at,
		};
		let write = tangram_index::Write::TouchCheckouts(Box::new(arg));
		let arg = tangram_index::write::Arg {
			writes: vec![write],
		};
		let output = self.write(arg).await??.into_iter().next();
		let Some(tangram_index::write::Output::Checkouts(checkouts)) = output else {
			return Err(tg::error!("unexpected write output"));
		};

		Ok(checkouts)
	}
}

impl tangram_index::checkout::Index for Index {
	async fn get_checkout_tokens(
		&self,
		id: &tg::Id,
		now: i64,
	) -> tg::Result<tg::authorization::Tokens> {
		self.get_checkout_tokens(id, now).await
	}

	async fn try_get_checkouts(
		&self,
		ids: &[tg::Id],
	) -> tg::Result<Vec<Option<tangram_index::checkout::Checkout>>> {
		self.try_get_checkouts(ids).await
	}

	async fn touch_checkouts(
		&self,
		ids: &[tg::Id],
		touched_at: i64,
		time_to_touch: std::time::Duration,
	) -> tg::Result<Vec<Option<tangram_index::checkout::Checkout>>> {
		self.touch_checkouts(ids, touched_at, time_to_touch).await
	}
}
