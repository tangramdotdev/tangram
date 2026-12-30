use {
	std::ops::ControlFlow,
	tangram_client::prelude::*,
	tangram_database::{self as db, prelude::*},
};

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
#[deser(rename_all = "snake_case", tag = "kind")]
pub enum Request {
	GroupGet(GroupGetRequest),
	List(ListRequest),
	Match(MatchRequest),
	OrganizationGet(OrganizationGetRequest),
	Resolve(ResolveRequest),
	SandboxGet(SandboxGetRequest),
	TagGet(TagGetRequest),
	UserGet(UserGetRequest),
}

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
#[deser(rename_all = "snake_case", tag = "kind")]
pub enum Response {
	GroupGet(GroupGetResponse),
	List(ListResponse),
	Match(MatchResponse),
	OrganizationGet(OrganizationGetResponse),
	Resolve(ResolveResponse),
	SandboxGet(SandboxGetResponse),
	TagGet(TagGetResponse),
	UserGet(UserGetResponse),
}

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct ResolveRequest {
	pub arg: tg::resolve::Arg,
	pub reference: tg::Reference,
}

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct ResolveResponse {
	pub output: Option<tg::resolve::Output>,
}

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct GroupGetRequest {
	pub arg: tg::group::get::Arg,
	pub id: tg::group::Id,
}

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct GroupGetResponse {
	pub output: Option<tg::group::get::Output>,
}

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct ListRequest {
	pub arg: tg::list::Arg,
}

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct ListResponse {
	pub output: tg::list::Output,
}

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct MatchRequest {
	pub arg: tg::match_::Arg,
}

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct MatchResponse {
	pub output: tg::match_::Output,
}

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct OrganizationGetRequest {
	pub arg: tg::organization::get::Arg,
	pub id: tg::organization::Id,
}

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct OrganizationGetResponse {
	pub output: Option<tg::organization::get::Output>,
}

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct SandboxGetRequest {
	pub arg: tg::sandbox::get::Arg,
	pub id: tg::sandbox::Id,
}

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct SandboxGetResponse {
	pub output: Option<tg::sandbox::get::Output>,
}

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct TagGetRequest {
	pub arg: tg::tag::get::Arg,
	pub id: tg::tag::Id,
}

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct TagGetResponse {
	pub output: Option<tg::tag::get::Output>,
}

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct UserGetRequest {
	pub arg: tg::user::get::Arg,
	pub id: tg::user::Id,
}

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct UserGetResponse {
	pub output: Option<tg::user::get::Output>,
}

pub async fn delete_responses_with_transaction(
	transaction: &tangram_server_database::Transaction<'_>,
	location: Option<tg::Location>,
) -> tg::Result<ControlFlow<u64, tangram_server_database::Error>> {
	let result = if let Some(location) = location {
		let location = location.without_region().to_string();
		let p = transaction.p();
		let statement = format!("delete from responses where location = {p}1;");
		transaction
			.execute(statement.into(), db::params![location])
			.await
	} else {
		let statement = "delete from responses;";
		transaction.execute(statement.into(), db::params![]).await
	};
	let count = tangram_server_database::retry!(result, "failed to delete the responses");
	Ok(ControlFlow::Break(count))
}

impl Request {
	#[must_use]
	pub fn matches_response(&self, response: &Response) -> bool {
		matches!(
			(self, response),
			(Self::GroupGet(_), Response::GroupGet(_))
				| (Self::List(_), Response::List(_))
				| (Self::Match(_), Response::Match(_))
				| (Self::OrganizationGet(_), Response::OrganizationGet(_))
				| (Self::Resolve(_), Response::Resolve(_))
				| (Self::SandboxGet(_), Response::SandboxGet(_))
				| (Self::TagGet(_), Response::TagGet(_))
				| (Self::UserGet(_), Response::UserGet(_))
		)
	}
}
