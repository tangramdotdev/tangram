use {
	super::Compiler,
	futures::{TryStreamExt as _, stream::FuturesOrdered},
	lsp_types as lsp,
	tangram_client::prelude::*,
};

#[derive(Debug)]
pub struct PrepareArg {
	pub module: tg::module::Data,
	pub position: tg::Position,
}

#[derive(Debug)]
pub struct PrepareOutput {
	pub items: Option<Vec<Item>>,
}

#[derive(Debug)]
pub struct IncomingArg {
	pub module: tg::module::Data,
	pub position: tg::Position,
}

#[derive(Debug)]
pub struct IncomingOutput {
	pub calls: Option<Vec<IncomingCall>>,
}

#[derive(Debug)]
pub struct OutgoingArg {
	pub module: tg::module::Data,
	pub position: tg::Position,
}

#[derive(Debug)]
pub struct OutgoingOutput {
	pub calls: Option<Vec<OutgoingCall>>,
}

#[derive(Debug)]
pub struct Item {
	pub name: String,
	pub kind: String,
	pub detail: Option<String>,
	pub module: tg::module::Data,
	pub range: tg::Range,
	pub selection: tg::Range,
	pub container_name: Option<String>,
	pub data: Option<ItemData>,
}

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
#[deser(rename_all = "camelCase")]
pub struct ItemData {
	pub module: tg::module::Data,
	pub position: tg::Position,
}

#[derive(Debug)]
pub struct IncomingCall {
	pub from: Item,
	pub from_ranges: Vec<tg::Range>,
}

#[derive(Debug)]
pub struct OutgoingCall {
	pub from_ranges: Vec<tg::Range>,
	pub to: Item,
}

impl Compiler {
	pub async fn call_hierarchy_prepare(
		&self,
		module: &tg::module::Data,
		position: tg::Position,
	) -> tg::Result<Option<Vec<Item>>> {
		// Create the arg.
		let arg = PrepareArg {
			module: module.clone(),
			position,
		};

		// Get the output.
		let output = self
			.backend(module.kind)
			.call_hierarchy_prepare(self, arg)
			.await?;

		Ok(output.items)
	}

	pub async fn call_hierarchy_incoming(
		&self,
		module: &tg::module::Data,
		position: tg::Position,
	) -> tg::Result<Option<Vec<IncomingCall>>> {
		// Create the arg.
		let arg = IncomingArg {
			module: module.clone(),
			position,
		};

		// Get the output.
		let output = self
			.backend(module.kind)
			.call_hierarchy_incoming(self, arg)
			.await?;

		Ok(output.calls)
	}

	pub async fn call_hierarchy_outgoing(
		&self,
		module: &tg::module::Data,
		position: tg::Position,
	) -> tg::Result<Option<Vec<OutgoingCall>>> {
		// Create the arg.
		let arg = OutgoingArg {
			module: module.clone(),
			position,
		};

		// Get the output.
		let output = self
			.backend(module.kind)
			.call_hierarchy_outgoing(self, arg)
			.await?;

		Ok(output.calls)
	}
}

impl Compiler {
	pub(crate) async fn handle_call_hierarchy_prepare_request(
		&self,
		params: lsp::CallHierarchyPrepareParams,
	) -> tg::Result<Option<Vec<lsp::CallHierarchyItem>>> {
		// Get the module.
		let module = self
			.module_for_lsp_uri(&params.text_document_position_params.text_document.uri)
			.await?;

		// Get the position for the request.
		let position = params.text_document_position_params.position;

		// Get the call hierarchy items.
		let items = self
			.call_hierarchy_prepare(&module, position.into())
			.await?;
		let Some(items) = items else {
			return Ok(None);
		};

		// Convert the items.
		let kind = module.kind;
		let items = items
			.into_iter()
			.map(|item| {
				let compiler = self.clone();
				async move { compiler.call_hierarchy_item_to_lsp(item, kind).await }
			})
			.collect::<FuturesOrdered<_>>()
			.try_collect::<Vec<_>>()
			.await?
			.into_iter()
			.flatten()
			.collect();

		Ok(Some(items))
	}

	pub(crate) async fn handle_call_hierarchy_incoming_calls_request(
		&self,
		params: lsp::CallHierarchyIncomingCallsParams,
	) -> tg::Result<Option<Vec<lsp::CallHierarchyIncomingCall>>> {
		// Determine the module and position.
		let (module, position) = self
			.call_hierarchy_item_data_to_module_and_position(params.item)
			.await?;

		// Get incoming calls.
		let calls = self.call_hierarchy_incoming(&module, position).await?;
		let Some(calls) = calls else {
			return Ok(None);
		};

		// Convert the calls.
		let kind = module.kind;
		let calls = calls
			.into_iter()
			.map(|call| {
				let compiler = self.clone();
				async move {
					let from_module = call.from.module.clone();
					let Some(from) = compiler.call_hierarchy_item_to_lsp(call.from, kind).await?
					else {
						return Ok(None);
					};
					let from_ranges = compiler
						.lsp_ranges(&from_module, call.from_ranges, kind)
						.await?;
					let call = lsp::CallHierarchyIncomingCall { from, from_ranges };
					Ok::<_, tg::Error>(Some(call))
				}
			})
			.collect::<FuturesOrdered<_>>()
			.try_collect::<Vec<_>>()
			.await?
			.into_iter()
			.flatten()
			.collect();

		Ok(Some(calls))
	}

	pub(crate) async fn handle_call_hierarchy_outgoing_calls_request(
		&self,
		params: lsp::CallHierarchyOutgoingCallsParams,
	) -> tg::Result<Option<Vec<lsp::CallHierarchyOutgoingCall>>> {
		// Determine the module and position.
		let (module, position) = self
			.call_hierarchy_item_data_to_module_and_position(params.item)
			.await?;

		// Get outgoing calls.
		let calls = self.call_hierarchy_outgoing(&module, position).await?;
		let Some(calls) = calls else {
			return Ok(None);
		};

		// Convert the calls, whose ranges are in the module of the requested item.
		let kind = module.kind;
		let calls = calls
			.into_iter()
			.map(|call| {
				let compiler = self.clone();
				let module = module.clone();
				async move {
					let Some(to) = compiler.call_hierarchy_item_to_lsp(call.to, kind).await? else {
						return Ok(None);
					};
					let from_ranges = compiler.lsp_ranges(&module, call.from_ranges, kind).await?;
					let call = lsp::CallHierarchyOutgoingCall { to, from_ranges };
					Ok::<_, tg::Error>(Some(call))
				}
			})
			.collect::<FuturesOrdered<_>>()
			.try_collect::<Vec<_>>()
			.await?
			.into_iter()
			.flatten()
			.collect();

		Ok(Some(calls))
	}

	async fn call_hierarchy_item_data_to_module_and_position(
		&self,
		item: lsp::CallHierarchyItem,
	) -> tg::Result<(tg::module::Data, tg::Position)> {
		if let Some(data) = item.data
			&& let Ok(data) = tangram_util::json::from_value::<ItemData>(data)
		{
			return Ok((data.module, data.position));
		}

		let module = self.module_for_lsp_uri(&item.uri).await?;
		let position = item.selection_range.start.into();
		Ok((module, position))
	}

	/// Convert an item that a language service for a module of the given kind returned, mapping its locations in bindings to the home of its module's interface, or returning `None` if it has no place there.
	async fn call_hierarchy_item_to_lsp(
		&self,
		item: Item,
		service: tg::module::Kind,
	) -> tg::Result<Option<lsp::CallHierarchyItem>> {
		let Item {
			name,
			kind,
			detail,
			module,
			range,
			selection,
			container_name,
			data,
		} = item;

		// Map the selection, and the range, which is the selection if the range has no place in the home.
		let location = tg::module::data::Location {
			module: module.clone(),
			range: selection,
		};
		let Some(selection) = self.try_lsp_location(&location, service).await? else {
			return Ok(None);
		};
		let location = tg::module::data::Location { module, range };
		let range = self
			.try_lsp_location(&location, service)
			.await?
			.filter(|location| location.uri == selection.uri)
			.map_or(selection.range, |location| location.range);

		// Create the item.
		let kind = symbol_kind_for_script_element_kind(&kind);
		let data = data.map(|data| tangram_util::json::to_value(&data).unwrap());
		let item = lsp::CallHierarchyItem {
			name,
			kind,
			tags: None,
			detail: detail.or(container_name),
			uri: selection.uri,
			range,
			selection_range: selection.range,
			data,
		};

		Ok(Some(item))
	}
}

fn symbol_kind_for_script_element_kind(kind: &str) -> lsp::SymbolKind {
	match kind {
		"class" | "local class" => lsp::SymbolKind::CLASS,
		"enum" => lsp::SymbolKind::ENUM,
		"enum member" => lsp::SymbolKind::ENUM_MEMBER,
		"interface" => lsp::SymbolKind::INTERFACE,
		"module" | "external module name" => lsp::SymbolKind::MODULE,
		"type" | "primitive type" | "type parameter" => lsp::SymbolKind::TYPE_PARAMETER,
		"const" => lsp::SymbolKind::CONSTANT,
		"property" | "accessor" | "getter" | "setter" => lsp::SymbolKind::PROPERTY,
		"method" => lsp::SymbolKind::METHOD,
		"function" | "local function" => lsp::SymbolKind::FUNCTION,
		"constructor" | "construct" => lsp::SymbolKind::CONSTRUCTOR,
		"directory" | "script" => lsp::SymbolKind::FILE,
		_ => lsp::SymbolKind::VARIABLE,
	}
}
