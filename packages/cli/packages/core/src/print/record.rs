use {
	super::{Cell, Table},
	indexmap::IndexMap,
	tangram_client::prelude::*,
};

pub type Fields = IndexMap<&'static str, Cell>;

pub trait Record {
	fn fields(&self, pretty: bool) -> tg::Result<Fields>;

	fn table(&self) -> tg::Result<Table> {
		let mut table = Table::from_fields(self.fields(false)?, None);
		table.sort();
		Ok(table)
	}
}

impl Record for tg::checkpoint::count::Output {
	fn fields(&self, _pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		fields.insert("count", Cell::number(self.count));
		Ok(fields)
	}
}

impl Record for tg::checkpoint::watch::Output {
	fn fields(&self, _pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		fields.insert("watch", Cell::number(self.watch));
		Ok(fields)
	}
}

impl Record for tg::checkpoint::wait::Output {
	fn fields(&self, pretty: bool) -> tg::Result<Fields> {
		match self {
			Self::Count(output) => output.fields(pretty),
			Self::Hit(hit) => Ok(Fields::from([
				("hit", Cell::number(hit.hit)),
				("params", Cell::structured(&hit.params, pretty)?),
			])),
		}
	}
}

impl Record for tg::clean::Output {
	fn fields(&self, _pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		fields.insert("cached_responses", Cell::number(self.cached_responses));
		fields.insert("checkout_bytes", Cell::number(self.checkout_bytes));
		fields.insert("checkout_files", Cell::number(self.checkout_files));
		fields.insert("checkouts", Cell::number(self.checkouts));
		fields.insert("object_bytes", Cell::number(self.object_bytes));
		fields.insert("objects", Cell::number(self.objects));
		fields.insert("processes", Cell::number(self.processes));
		fields.insert("sandboxes", Cell::number(self.sandboxes));
		if let Some(value) = &self.unfinished_cutoff {
			fields.insert("unfinished_cutoff", Cell::timestamp(*value));
		}
		Ok(fields)
	}
}

impl Record for tg::clock::get::Output {
	fn fields(&self, _pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		fields.insert("now", Cell::text(self.now));
		Ok(fields)
	}
}

impl Record for tg::grant::Data {
	fn fields(&self, _pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		fields.insert("created_at", Cell::timestamp(self.created_at));
		fields.insert("creator", Cell::text(&self.creator));
		fields.insert("id", Cell::id(&self.id));
		fields.insert("permissions", Cell::text(self.permissions));
		fields.insert("resource", Cell::id(&self.resource));
		fields.insert("subject", Cell::text(&self.subject));
		Ok(fields)
	}
}

impl Record for tg::group::Data {
	fn fields(&self, _pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		fields.insert("id", Cell::id(&self.id));
		fields.insert("name", Cell::text(&self.name));
		if let Some(value) = &self.parent {
			fields.insert("parent", Cell::id(value));
		}
		fields.insert("specifier", Cell::text(&self.specifier));
		Ok(fields)
	}
}

impl Record for tg::secret::Data {
	fn fields(&self, _pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		fields.insert("id", Cell::id(&self.id));
		fields.insert("name", Cell::text(&self.name));
		if let Some(value) = &self.parent {
			fields.insert("parent", Cell::id(value));
		}
		fields.insert("specifier", Cell::text(&self.specifier));
		Ok(fields)
	}
}

impl Record for tg::Health {
	fn fields(&self, pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		if let Some(value) = &self.database {
			fields.insert("database", Cell::structured(value, pretty)?);
		}
		if let Some(value) = &self.diagnostics {
			fields.insert("diagnostics", Cell::structured(value, pretty)?);
		}
		if let Some(value) = &self.processes {
			fields.insert("processes", Cell::structured(value, pretty)?);
		}
		if let Some(value) = &self.version {
			fields.insert("version", Cell::text(value));
		}
		Ok(fields)
	}
}

impl Record for tg::object::Availability {
	fn fields(&self, _pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		fields.insert("subtree", Cell::boolean(self.subtree));
		Ok(fields)
	}
}

impl Record for tg::organization::Data {
	fn fields(&self, _pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		fields.insert("id", Cell::id(&self.id));
		fields.insert("name", Cell::text(&self.name));
		fields.insert("specifier", Cell::text(&self.specifier));
		Ok(fields)
	}
}

impl Record for tg::process::get::Output {
	fn fields(&self, pretty: bool) -> tg::Result<Fields> {
		let data = &self.data;
		let command = match &data.command {
			tg::Either::Left(command) => {
				let object = tg::command::Object::try_from_data(command.as_ref().clone())?;
				Cell::tgon(tg::Command::with_object(object).into())
			},
			tg::Either::Right(id) => Cell::id(id),
		};
		let mut fields = Fields::new();
		fields.insert("cacheable", Cell::boolean(data.cacheable));
		if let Some(value) = &data.children {
			fields.insert("children", Cell::structured(value, pretty)?);
		}
		if !data.checksum.is_empty() {
			fields.insert("checksum", Cell::structured(&data.checksum, pretty)?);
		}
		fields.insert("command", command);
		fields.insert("created_at", Cell::timestamp(data.created_at));
		fields.insert("creator", Cell::text(&data.creator));
		if let Some(value) = &data.debug {
			fields.insert("debug", Cell::structured(value, pretty)?);
		}
		if let Some(value) = &data.error {
			let error = match value {
				tg::Either::Left(error) => {
					Cell::tgon(tg::Error::try_from((**error).clone())?.into())
				},
				tg::Either::Right(id) => Cell::id(id),
			};
			fields.insert("error", error);
		}
		if let Some(value) = &data.exit {
			fields.insert("exit", super::process::exit(Some(*value)));
		}
		if let Some(value) = &data.finished_at {
			fields.insert("finished_at", Cell::timestamp(*value));
		}
		fields.insert("host", Cell::text(&data.host));
		fields.insert("id", Cell::id(&self.id));
		if let Some(value) = &data.log {
			fields.insert("log", Cell::id(value));
		}
		if let Some(value) = &data.output {
			fields.insert(
				"output",
				Cell::tgon(tg::Value::try_from_data(value.clone())?),
			);
		}
		fields.insert("owner", Cell::text(&data.owner));
		fields.insert("retry", Cell::boolean(data.retry));
		if let Some(value) = &data.sandbox {
			fields.insert("sandbox", Cell::id(value));
		}
		if let Some(value) = &data.started_at {
			fields.insert("started_at", Cell::timestamp(*value));
		}
		fields.insert("status", super::process::outcome(data));
		fields.insert("stderr", Cell::text(&data.stderr));
		fields.insert("stdin", Cell::text(&data.stdin));
		fields.insert("stdout", Cell::text(&data.stdout));
		if let Some(value) = &data.tty {
			fields.insert("tty", Cell::structured(value, pretty)?);
		}
		Ok(fields)
	}
}

impl Record for tg::process::spawn::Output {
	fn fields(&self, pretty: bool) -> tg::Result<Fields> {
		let process = match &self.process {
			tg::Either::Left(pid) => Cell::number(pid),
			tg::Either::Right(id) => Cell::id(id),
		};
		let mut fields = Fields::new();
		fields.insert("cached", Cell::boolean(self.cached));
		if let Some(value) = &self.command {
			fields.insert("command", Cell::id(value));
		}
		if let Some(value) = &self.lease {
			fields.insert("lease", Cell::text(value));
		}
		if let Some(value) = &self.location {
			fields.insert("location", Cell::text(value));
		}
		if let Some(value) = &self.outcome {
			fields.insert("outcome", Cell::structured(value, pretty)?);
		}
		fields.insert("process", process);
		Ok(fields)
	}
}

impl Record for tg::process::outcome::Data {
	fn fields(&self, pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		if let Some(value) = &self.checksum {
			fields.insert("checksum", Cell::text(value));
		}
		if let Some(value) = &self.error {
			fields.insert("error", Cell::structured(value, pretty)?);
		}
		fields.insert("exit", super::process::exit(Some(self.exit)));
		if let Some(value) = &self.output {
			fields.insert(
				"output",
				Cell::tgon(tg::Value::try_from_data(value.clone())?),
			);
		}
		Ok(fields)
	}
}

impl Record for tg::remote::Data {
	fn fields(&self, _pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		fields.insert("id", Cell::id(&self.id));
		fields.insert("name", Cell::text(&self.name));
		fields.insert("principal", Cell::text(&self.principal));
		fields.insert("trusted", Cell::boolean(self.trusted));
		fields.insert("url", Cell::text(&self.url));
		Ok(fields)
	}
}

impl Record for tg::runner::Data {
	fn fields(&self, _pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		fields.insert("created_at", Cell::timestamp(self.created_at));
		fields.insert("id", Cell::id(&self.id));
		if let Some(value) = &self.owner {
			fields.insert("owner", Cell::text(value));
		}
		Ok(fields)
	}
}

impl Record for tg::runner::create::Output {
	fn fields(&self, _pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		fields.insert("id", Cell::id(&self.data.id));
		if let Some(token) = &self.token.token {
			fields.insert("token", Cell::text(token));
		}
		fields.insert("token_id", Cell::id(&self.token.id));
		Ok(fields)
	}
}

impl Record for tg::runner::token::Data {
	fn fields(&self, _pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		fields.insert("created_at", Cell::timestamp(self.created_at));
		fields.insert("id", Cell::id(&self.id));
		if let Some(value) = &self.token {
			fields.insert("token", Cell::text(value));
		}
		Ok(fields)
	}
}

impl Record for tg::user::token::Data {
	fn fields(&self, _pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		fields.insert("created_at", Cell::timestamp(self.created_at));
		fields.insert("id", Cell::id(&self.id));
		if let Some(value) = &self.token {
			fields.insert("token", Cell::text(value));
		}
		Ok(fields)
	}
}

impl Record for tg::sandbox::Data {
	fn fields(&self, pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		if let Some(value) = &self.allocation {
			fields.insert("allocation", Cell::structured(value, pretty)?);
		}
		fields.insert("boot", Cell::number(self.boot));
		if let Some(value) = &self.cpu {
			fields.insert("cpu", Cell::structured(value, pretty)?);
		}
		fields.insert("creator", Cell::text(&self.creator));
		if let Some(value) = &self.error {
			fields.insert("error", Cell::structured(value, pretty)?);
		}
		if let Some(value) = &self.expires_at {
			fields.insert("expires_at", Cell::timestamp(*value));
		}
		if let Some(value) = &self.hostname {
			fields.insert("hostname", Cell::text(value));
		}
		fields.insert("id", Cell::id(&self.id));
		if let Some(value) = &self.memory {
			fields.insert("memory", Cell::structured(value, pretty)?);
		}
		fields.insert("mounts", Cell::structured(&self.mounts, pretty)?);
		if let Some(value) = &self.network {
			fields.insert("network", Cell::structured(value, pretty)?);
		}
		fields.insert("owner", Cell::text(&self.owner));
		fields.insert("status", super::sandbox::status(self.status));
		if let Some(value) = &self.stopped_at {
			fields.insert("stopped_at", Cell::timestamp(*value));
		}
		if let Some(value) = &self.storage {
			fields.insert("storage", Cell::structured(value, pretty)?);
		}
		if let Some(value) = &self.time_to_live {
			fields.insert("time_to_live", Cell::duration(*value));
		}
		if let Some(value) = &self.time_to_stop {
			fields.insert("time_to_stop", Cell::duration(*value));
		}
		if let Some(value) = &self.usage {
			fields.insert("usage", Cell::structured(value, pretty)?);
		}
		Ok(fields)
	}
}

impl Record for tg::sandbox::outcome::Data {
	fn fields(&self, pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		if let Some(value) = &self.error {
			fields.insert("error", Cell::structured(value, pretty)?);
		}
		Ok(fields)
	}
}

impl Record for tg::tag::Data {
	fn fields(&self, pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		fields.insert("id", Cell::id(&self.id));
		fields.insert("name", Cell::text(&self.name));
		if let Some(value) = &self.parent {
			fields.insert("parent", Cell::id(value));
		}
		fields.insert("specifier", Cell::text(&self.specifier));
		fields.insert("target", Cell::structured(&self.target, pretty)?);
		Ok(fields)
	}
}

impl Record for tg::user::Data {
	fn fields(&self, pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		fields.insert("emails", Cell::structured(&self.emails, pretty)?);
		fields.insert("id", Cell::id(&self.id));
		fields.insert("name", Cell::text(&self.name));
		fields.insert("specifier", Cell::text(&self.specifier));
		Ok(fields)
	}
}

impl Record for tg::usage::Output {
	fn fields(&self, _pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		fields.insert("account", Cell::id(&self.account));
		fields.insert("end", Cell::text(self.period.end));
		fields.insert("object_count", Cell::number(self.object_count));
		fields.insert("object_size", Cell::number(self.object_size));
		fields.insert("process_count", Cell::number(self.process_count));
		fields.insert("sandbox_count", Cell::number(self.sandbox_count));
		fields.insert(
			"sandbox_cpu_consumption",
			Cell::number(self.sandbox_cpu_consumption),
		);
		fields.insert(
			"sandbox_cpu_reservation",
			Cell::number(self.sandbox_cpu_reservation),
		);
		fields.insert(
			"sandbox_memory_consumption",
			Cell::number(self.sandbox_memory_consumption),
		);
		fields.insert(
			"sandbox_memory_reservation",
			Cell::number(self.sandbox_memory_reservation),
		);
		fields.insert(
			"sandbox_storage_consumption",
			Cell::number(self.sandbox_storage_consumption),
		);
		fields.insert(
			"sandbox_storage_reservation",
			Cell::number(self.sandbox_storage_reservation),
		);
		fields.insert("start", Cell::text(self.period.start));
		Ok(fields)
	}
}

impl Record for tg::watch::Data {
	fn fields(&self, pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		fields.insert("id", Cell::id(&self.id));
		fields.insert("options", Cell::structured(&self.options, pretty)?);
		fields.insert("path", Cell::text(self.path.display()));
		Ok(fields)
	}
}

impl Record for tg::list::Item {
	fn fields(&self, _pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		fields.insert("id", Cell::id(&self.node.node));
		if let Some(value) = &self.parent {
			fields.insert("parent", Cell::id(value));
		}
		fields.insert("specifier", Cell::text(&self.specifier));
		if let Some(value) = &self.target {
			fields.insert("target", Cell::id(&value.node));
		}
		Ok(fields)
	}
}

impl Record for tg::graph::data::Pointer {
	fn fields(&self, _pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		fields.insert("graph", Cell::id(&self.graph));
		fields.insert("index", Cell::number(self.index));
		fields.insert("kind", Cell::text(self.kind));
		Ok(fields)
	}
}

impl Record for tg::Id {
	fn fields(&self, _pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		fields.insert("id", Cell::id(self));
		Ok(fields)
	}
}

impl Record for tg::object::get::Output {
	fn fields(&self, pretty: bool) -> tg::Result<Fields> {
		let mut fields = Fields::new();
		if let Some(value) = &self.availability {
			fields.insert("availability", Cell::structured(value, pretty)?);
		}
		fields.insert(
			"bytes",
			Cell::text(tangram_util::serde::BytesBase64::encode(&self.bytes)),
		);
		if let Some(value) = &self.metadata {
			fields.insert("metadata", Cell::structured(value, pretty)?);
		}
		fields.insert("permissions", Cell::structured(&self.permissions, pretty)?);
		Ok(fields)
	}
}

// Compact list items carry a referent and expanded items reuse the resource's record.
macro_rules! list_item {
	($item:ty, |$output:ident| $record:expr $(, $date:ident)?) => {
		impl Record for $item {
			fn fields(&self, pretty: bool) -> tg::Result<Fields> {
				match self {
					tg::Either::Left($output) => {
						let fields = $record.fields(pretty)?;
						$(let mut fields = fields;
						fields.insert(stringify!($date), Cell::age($output.data.$date));)?
						Ok(fields)
					},
					tg::Either::Right(reference) => Ok(Fields::from([("id", Cell::id(&reference.node))])),
				}
			}
		}
	};
}

list_item!(tg::grant::list::Item, |output| output.data);
list_item!(tg::process::list::Item, |output| output, created_at);
list_item!(tg::remote::list::Item, |output| output.data);
list_item!(tg::runner::list::Item, |output| output.data, created_at);
list_item!(
	tg::runner::token::list::Item,
	|output| output.data,
	created_at
);
list_item!(tg::sandbox::list::Item, |output| output.data);
list_item!(
	tg::user::token::list::Item,
	|output| output.data,
	created_at
);
