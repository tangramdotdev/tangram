use {
	crate::{
		Context, Session,
		database::{self, Transaction},
	},
	std::ops::ControlFlow,
	tangram_client::prelude::*,
};

impl Session {
	// Issue automatic grants for anonymous tag writes on behalf of the server.
	pub async fn grant_tag_or_group_with_transaction(
		&self,
		transaction: &Transaction<'_>,
		arg: tg::grant::grant::Arg,
		batch: &mut tangram_index::write::Arg,
	) -> tg::Result<ControlFlow<(tg::grant::Data, bool), database::Error>> {
		let root;
		let session = if matches!(self.context.principal, tg::Principal::Anonymous) {
			if self.server.components.billing.configured() {
				return Err(tg::error!("unauthorized"));
			}
			root = self.server.session(&Context::root());
			&root
		} else {
			self
		};
		self.server
			.components
			.grant
			.grant_with_transaction(session, transaction, arg, batch)
			.await
	}
}

impl tg::instance::Grant for Session {
	async fn grant(&self, arg: tg::grant::grant::Arg) -> tg::Result<tg::grant::grant::Output> {
		self.server.components.grant.grant(self, arg).await
	}

	async fn revoke(&self, arg: tg::grant::revoke::Arg) -> tg::Result<()> {
		self.server.components.grant.revoke(self, arg).await
	}

	async fn try_delete_grant(
		&self,
		grant: &tg::grant::Id,
		arg: tg::grant::delete::Arg,
	) -> tg::Result<Option<()>> {
		self.server
			.components
			.grant
			.try_delete_grant(self, grant, arg)
			.await
	}

	async fn try_get_grant(
		&self,
		grant: &tg::grant::Id,
		arg: tg::grant::get::Arg,
	) -> tg::Result<Option<tg::grant::get::Output>> {
		self.server
			.components
			.grant
			.try_get_grant(self, grant, arg)
			.await
	}

	async fn list_grants(
		&self,
		arg: tg::grant::list::Arg,
	) -> tg::Result<Option<tg::grant::list::Output>> {
		self.server.components.grant.list_grants(self, arg).await
	}
}
