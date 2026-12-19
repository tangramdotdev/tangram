use {
	super::{Cell, record::Fields},
	tangram_client::prelude::*,
};

pub trait Response {
	fn metadata(&self, pretty: bool) -> tg::Result<Fields>;
}

macro_rules! response {
	($($ty:ty),+ => |$output:ident| $body:expr) => {
		$(impl Response for $ty {
			fn metadata(&$output, _pretty: bool) -> tg::Result<Fields> {
				Ok($body)
			}
		})+
	};
}

response!(
	tg::grant::grant::Output,
	tg::remote::get::Output,
	tg::runner::token::create::Output,
	tg::secret::create::Output,
	tg::secret::get::Output,
	tg::secret::write::Output,
	tg::user::token::create::Output,
	tg::watch::get::Output => |self| Fields::new()
);

response!(
	tg::grant::get::Output,
	tg::group::create::Output,
	tg::group::get::Output,
	tg::organization::create::Output,
	tg::organization::get::Output,
	tg::runner::get::Output,
	tg::runner::token::get::Output,
	tg::sandbox::get::Output,
	tg::tag::get::Output,
	tg::user::get::Output,
	tg::user::token::get::Output => |self| location(self.location.as_ref())
);

response!(
	tg::grant::list::Output,
	tg::group::members::list::Output,
	tg::list::Output,
	tg::organization::members::list::Output,
	tg::process::list::Output,
	tg::remote::list::Output,
	tg::runner::list::Output,
	tg::runner::token::list::Output,
	tg::sandbox::list::Output,
	tg::user::token::list::Output,
	tg::watch::list::Output => |self| cursor(self.cursor.as_deref())
);

impl Response for tg::process::get::Output {
	fn metadata(&self, pretty: bool) -> tg::Result<Fields> {
		let mut fields = location(self.location.as_ref());
		if let Some(availability) = &self.availability {
			fields.insert("availability", Cell::structured(availability, pretty)?);
		}
		fields.insert("id", Cell::id(&self.id));
		if let Some(metadata) = &self.metadata {
			fields.insert("metadata", Cell::structured(metadata, pretty)?);
		}
		fields.insert("permissions", Cell::structured(&self.permissions, pretty)?);
		Ok(fields)
	}
}

impl Response for tg::user::login::wait::Output {
	fn metadata(&self, _pretty: bool) -> tg::Result<Fields> {
		let mut fields = location(self.location.as_ref());
		fields.insert("token", Cell::text(&self.token));
		Ok(fields)
	}
}

fn cursor(cursor: Option<&str>) -> Fields {
	cursor
		.map(|value| ("cursor", Cell::text(value)))
		.into_iter()
		.collect()
}

fn location(location: Option<&tg::Location>) -> Fields {
	location
		.map(|value| ("location", Cell::text(value)))
		.into_iter()
		.collect()
}
