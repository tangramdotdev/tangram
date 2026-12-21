use crate::prelude::*;

pub trait Organization: Clone + Unpin + Send + Sync + 'static {
	fn create_organization(
		&self,
		arg: tg::organization::create::Arg,
	) -> impl Future<Output = tg::Result<tg::organization::create::Output>> + Send;

	fn try_get_organization(
		&self,
		organization: &tg::organization::Selector,
		arg: tg::organization::get::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::organization::get::Output>>> + Send;

	fn try_get_organization_usage(
		&self,
		organization: &tg::organization::Selector,
		arg: tg::usage::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::usage::Output>>> + Send;

	fn delete_organization(
		&self,
		organization: &tg::organization::Selector,
		arg: tg::organization::delete::Arg,
	) -> impl Future<Output = tg::Result<()>> + Send {
		async move {
			self.try_delete_organization(organization, arg)
				.await?
				.ok_or_else(|| tg::error!("failed to find the organization"))
		}
	}

	fn try_delete_organization(
		&self,
		organization: &tg::organization::Selector,
		arg: tg::organization::delete::Arg,
	) -> impl Future<Output = tg::Result<Option<()>>> + Send;

	/// Collect all pages, using the limit as the page size and the cursor as the starting point.
	fn list_all_organization_members(
		&self,
		organization: &tg::organization::Selector,
		mut arg: tg::organization::members::list::Arg,
	) -> impl Future<Output = tg::Result<tg::organization::members::list::Output>> + Send {
		async move {
			let mut output = self
				.list_organization_members(organization, arg.clone())
				.await?;
			while let Some(cursor) = output.cursor.take() {
				arg.cursor = Some(cursor);
				let page = self
					.list_organization_members(organization, arg.clone())
					.await?;
				output.items.extend(page.items);
				output.cursor = page.cursor;
			}
			Ok(output)
		}
	}

	fn list_organization_members(
		&self,
		organization: &tg::organization::Selector,
		arg: tg::organization::members::list::Arg,
	) -> impl Future<Output = tg::Result<tg::organization::members::list::Output>> + Send;

	fn add_organization_member(
		&self,
		organization: &tg::organization::Selector,
		arg: tg::organization::members::add::Arg,
	) -> impl Future<Output = tg::Result<()>> + Send;

	fn remove_organization_member(
		&self,
		organization: &tg::organization::Selector,
		member: &tg::organization::Member,
		arg: tg::organization::members::remove::Arg,
	) -> impl Future<Output = tg::Result<Option<()>>> + Send;

	fn manage_organization_billing(
		&self,
		organization: &tg::organization::Selector,
		arg: tg::organization::billing::manage::Arg,
	) -> impl Future<Output = tg::Result<tg::organization::billing::manage::Output>> + Send;
}

impl tg::instance::Organization for tg::Client {
	async fn create_organization(
		&self,
		arg: tg::organization::create::Arg,
	) -> tg::Result<tg::organization::create::Output> {
		self.session(&self.context).create_organization(arg).await
	}

	async fn try_get_organization(
		&self,
		organization: &tg::organization::Selector,
		arg: tg::organization::get::Arg,
	) -> tg::Result<Option<tg::organization::get::Output>> {
		self.session(&self.context)
			.try_get_organization(organization, arg)
			.await
	}

	async fn try_get_organization_usage(
		&self,
		organization: &tg::organization::Selector,
		arg: tg::usage::Arg,
	) -> tg::Result<Option<tg::usage::Output>> {
		self.session(&self.context)
			.try_get_organization_usage(organization, arg)
			.await
	}

	async fn try_delete_organization(
		&self,
		organization: &tg::organization::Selector,
		arg: tg::organization::delete::Arg,
	) -> tg::Result<Option<()>> {
		self.session(&self.context)
			.try_delete_organization(organization, arg)
			.await
	}

	async fn list_organization_members(
		&self,
		organization: &tg::organization::Selector,
		arg: tg::organization::members::list::Arg,
	) -> tg::Result<tg::organization::members::list::Output> {
		self.session(&self.context)
			.list_organization_members(organization, arg)
			.await
	}

	async fn add_organization_member(
		&self,
		organization: &tg::organization::Selector,
		arg: tg::organization::members::add::Arg,
	) -> tg::Result<()> {
		self.session(&self.context)
			.add_organization_member(organization, arg)
			.await
	}

	async fn remove_organization_member(
		&self,
		organization: &tg::organization::Selector,
		member: &tg::organization::Member,
		arg: tg::organization::members::remove::Arg,
	) -> tg::Result<Option<()>> {
		self.session(&self.context)
			.remove_organization_member(organization, member, arg)
			.await
	}

	async fn manage_organization_billing(
		&self,
		organization: &tg::organization::Selector,
		arg: tg::organization::billing::manage::Arg,
	) -> tg::Result<tg::organization::billing::manage::Output> {
		self.session(&self.context)
			.manage_organization_billing(organization, arg)
			.await
	}
}
