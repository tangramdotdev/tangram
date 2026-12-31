use {
	super::{Item, Options, data, log, search::Search},
	crossterm::{
		self as ct,
		event::{KeyModifiers, MouseEventKind},
	},
	futures::{StreamExt as _, TryStreamExt as _, stream::FuturesUnordered},
	num::ToPrimitive as _,
	ratatui::{self as tui, prelude::*},
	std::{
		cell::RefCell,
		collections::{BTreeMap, HashSet},
		pin::pin,
		rc::{Rc, Weak},
		sync::{
			Arc,
			atomic::{AtomicU32, Ordering},
		},
	},
	tangram_cli_core::print,
	tangram_client::prelude::*,
	tangram_futures::task::Task,
	unicode_width::UnicodeWidthStr,
};

const SPINNER: [char; 10] = ['⠋', '⠙', '⠹', '⠸', '⠼', '⠴', '⠦', '⠧', '⠇', '⠏'];

type NodeUpdateSender = std::sync::mpsc::Sender<Box<dyn FnOnce(Rc<RefCell<Node>>) + Send>>;

type NodeUpdateReceiver = std::sync::mpsc::Receiver<Box<dyn FnOnce(Rc<RefCell<Node>>) + Send>>;

pub struct Tree {
	client: tg::Client,
	collapse_process_children: bool,
	counter: UpdateCounter,
	num_rendered_columns: usize,
	pending: Vec<tg::process::Id>,
	rect: Option<Rect>,
	roots: Vec<Root>,
	scroll: (usize, usize),
	pub(super) search: Option<Search>,
	selected: Rc<RefCell<Node>>,
	selection_changed: bool,
	visible: bool,
}

#[derive(Clone, Copy)]
pub(super) enum Find {
	Failure { backwards: bool },
	Search { backwards: bool },
	Unfinished { backwards: bool },
}

pub(super) enum Selection {
	Children(tg::Process),
	Item(Item),
}

struct Root {
	alternate: Option<(Rc<RefCell<Node>>, (usize, usize))>,
	node: Rc<RefCell<Node>>,
	opposite: Option<Rc<RefCell<Node>>>,
	original: Rc<RefCell<Node>>,
	scroll: (usize, usize),
}

struct Node {
	auto_expanded: bool,
	children: Vec<Rc<RefCell<Self>>>,
	counter: UpdateCounter,
	depth: u32,
	details: Option<Request>,
	details_needed: bool,
	expanded: Option<bool>,
	expanded_nodes: Rc<RefCell<HashSet<NodeID>>>,
	expansion: Option<Request>,
	expansion_finished: bool,
	finished_at: Option<i64>,
	guard: Option<UpdateGuard>,
	has_log: bool,
	indicator: Option<Indicator>,
	item: Option<tg::Named<Item>>,
	label: Option<String>,
	options: Rc<Options>,
	parent: Option<Weak<RefCell<Self>>>,
	started_at: Option<i64>,
	status: Option<tg::process::Status>,
	subscription: Option<Request>,
	title: String,
}

struct Details {
	finished_at: Option<i64>,
	has_log: bool,
	indicator: Indicator,
	started_at: Option<i64>,
}

struct Request {
	receiver: NodeUpdateReceiver,
	_task: Task<()>,
}

#[derive(Default)]
pub(super) struct Inline {
	logs: BTreeMap<tg::process::Id, InlineLog>,
	rows: Vec<Row>,
}

struct InlineLog {
	line: Rc<RefCell<Option<String>>>,
	_task: Task<()>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct NodeID(tg::Id);

#[derive(Clone)]
struct UpdateCounter {
	num_pending: Arc<AtomicU32>,
	watch: tokio::sync::watch::Sender<()>,
}

struct UpdateGuard {
	num_pending: Arc<AtomicU32>,
	watch: tokio::sync::watch::Sender<()>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Indicator {
	Canceled,
	Error,
	Failed,
	Queued,
	Started,
	Succeeded,
}

struct Display {
	children: Vec<Self>,
	log: Option<tg::Process>,
	priority: u8,
	title: Line<'static>,
}

struct Row {
	line: Line<'static>,
	log: Option<tg::Process>,
	priority: u8,
}

impl Indicator {
	fn finished(data: &tg::process::Data) -> Self {
		if let Some(error) = &data.error
			&& let tg::Either::Left(error) = error
			&& matches!(error.code, Some(tg::error::Code::Cancellation))
		{
			Self::Canceled
		} else if data.error.is_some() || data.exit.is_some_and(|code| code != 0) {
			Self::Failed
		} else {
			Self::Succeeded
		}
	}

	fn span(self, now: u128) -> Span<'static> {
		match self {
			Self::Canceled => "⊘".yellow(),
			Self::Error => "?".red(),
			Self::Failed => "✗".red(),
			Self::Queued => "◌".yellow(),
			Self::Started => SPINNER[((now / 100) % 10).to_usize().unwrap()]
				.to_string()
				.blue(),
			Self::Succeeded => "✓".green(),
		}
	}
}

impl Node {
	fn resume(&mut self, client: &tg::Client) {
		self.subscribe(client);
		self.load_details(client);
		if self.expanded == Some(true) && !self.expansion_finished && self.expansion.is_none() {
			self.expand(client);
		}
	}

	fn subscribe(&mut self, client: &tg::Client) {
		if self.options.ancestors && self.options.inline {
			return;
		}
		if self.subscription.is_some() || self.status == Some(tg::process::Status::Finished) {
			return;
		}
		let Some(process) = self.process().cloned() else {
			return;
		};
		let (sender, receiver) = std::sync::mpsc::channel();
		let client = client.clone();
		let counter = self.counter.clone();
		let guard = counter.guard();
		let task = Task::spawn_local(move |_| async move {
			let _guard = guard;
			if Tree::process_update_task(&client, counter, &process, sender.clone())
				.await
				.is_err()
			{
				sender
					.send(Box::new(|node| {
						node.borrow_mut().indicator = Some(Indicator::Error);
					}))
					.ok();
			}
		});
		self.subscription = Some(Request {
			receiver,
			_task: task,
		});
	}

	fn set_status(&mut self, status: tg::process::Status) {
		if self.status == Some(status) {
			return;
		}

		// Keep the current row and inline log until the new details arrive.
		self.status = Some(status);
		self.details = None;
		self.details_needed = true;
	}

	fn load_details(&mut self, client: &tg::Client) {
		if !self.details_needed || self.details.is_some() {
			return;
		}
		let Some(status) = self.status else {
			return;
		};
		let process = self.process().unwrap().clone();
		let (sender, receiver): (NodeUpdateSender, _) = std::sync::mpsc::channel();
		let client = client.clone();
		let guard = self.counter.guard();
		let task = Task::spawn_local(move |_| async move {
			let result = Self::process_details(&client, &process, status).await;
			let update = move |node: Rc<RefCell<Node>>| {
				let mut node = node.borrow_mut();
				node.details = None;
				node.details_needed = false;
				match result {
					Ok(details) => {
						node.finished_at = details.finished_at;
						node.has_log = details.has_log;
						node.indicator = Some(details.indicator);
						node.started_at = details.started_at;
					},
					Err(_) => node.indicator = Some(Indicator::Error),
				}
				node.guard.replace(guard);
			};
			sender.send(Box::new(update)).ok();
		});
		self.details = Some(Request {
			receiver,
			_task: task,
		});
	}

	async fn process_details(
		client: &tg::Client,
		process: &tg::Process,
		status: tg::process::Status,
	) -> tg::Result<Details> {
		let details = match status {
			tg::process::Status::Finished => {
				let output = process
					.try_get_with_instance(client, tg::process::get::Options::default())
					.await?
					.ok_or_else(|| {
						tg::error!("failed to find the process, or to prove permission to it")
					})?;
				let data = output.data;
				Details {
					finished_at: data.finished_at,
					has_log: data.stderr.is_log() || data.stdout.is_log(),
					indicator: Indicator::finished(&data),
					started_at: data.started_at,
				}
			},
			tg::process::Status::Queued => Details {
				finished_at: None,
				has_log: false,
				indicator: Indicator::Queued,
				started_at: None,
			},
			tg::process::Status::Started => {
				let state = process.load_with_instance(client).await.ok();
				let has_log = state
					.as_ref()
					.is_some_and(|state| state.stderr.is_log() || state.stdout.is_log());
				let started_at = state
					.and_then(|state| state.started_at)
					.or_else(|| Some(seconds()));
				Details {
					finished_at: None,
					has_log,
					indicator: Indicator::Started,
					started_at,
				}
			},
		};
		Ok(details)
	}

	fn expand(&mut self, client: &tg::Client) {
		// Give each expansion a fresh queue so late updates cannot repopulate a collapsed node.
		let (sender, receiver) = std::sync::mpsc::channel();
		let client = client.clone();
		let counter = self.counter.clone();
		let guard = counter.guard();
		let selection = self.selection();
		let after = if self.options.ancestors {
			self.children
				.last()
				.and_then(|child| Tree::item_id(&child.borrow().item.as_ref()?.node))
		} else {
			None
		};
		// Resume the stream after the last child applied to the tree.
		let position = self.children.len().to_u64().unwrap();
		let options = self.options.clone();
		let task = Task::spawn_local(move |_| async move {
			let _guard = guard;
			Tree::expand_task(
				&client, counter, selection, &options, position, after, sender,
			)
			.await;
		});
		self.expansion = Some(Request {
			receiver,
			_task: task,
		});
		self.expanded = Some(true);
	}

	fn selection(&self) -> Selection {
		if let Some(item) = &self.item {
			return Selection::Item(item.node.clone());
		}

		// A children group identifies the process whose children it lists.
		let parent = self.parent.as_ref().and_then(Weak::upgrade).unwrap();
		let process = parent.borrow().process().unwrap().clone();

		Selection::Children(process)
	}

	fn process(&self) -> Option<&tg::Process> {
		let Item::Process(process) = &self.item.as_ref()?.node else {
			return None;
		};
		Some(process)
	}

	fn empty_group(&self) -> bool {
		self.item.is_none() && self.title.is_empty()
	}

	fn hidden(&self, collapse_process_children: bool) -> bool {
		if self.empty_group() {
			return true;
		}
		let collapse = if self.options.ancestors {
			false
		} else if self.options.graph {
			self.options.collapse_process_children
		} else {
			collapse_process_children
		};
		collapse
			&& matches!(self.indicator, Some(Indicator::Succeeded))
			&& self.children.iter().all(|child| {
				let child = child.borrow();
				if child.is_process() {
					child.hidden(collapse_process_children)
				} else {
					child.item.is_some()
						|| child
							.children
							.iter()
							.all(|child| child.borrow().hidden(collapse_process_children))
				}
			})
	}

	fn process_id(&self) -> Option<tg::process::Id> {
		self.process()?.id().right().cloned()
	}

	fn is_process(&self) -> bool {
		self.process().is_some()
	}

	fn compact_title(&self, width: usize) -> String {
		let title = self.title.replace(char::is_control, " ");
		if title.width() <= width {
			return title;
		}
		if width >= 8
			&& let Some(id) = self.process_id()
			&& title == id.to_string()
		{
			let suffix = &title[title.len() - (width - 5)..];
			return format!("pcs_…{suffix}");
		}
		let text = tangram_cli_core::progress::clip(&title, width.saturating_sub(1));
		format!("{text}…")
	}

	fn icon(&self) -> Span<'static> {
		match self.item.as_ref().map(|item| &item.node) {
			None => "⋮".dim(),
			Some(Item::Group(_)) => "⊞".blue(),
			Some(Item::Id(_)) => "·".dim(),
			Some(Item::Organization(_)) => "▥".magenta(),
			Some(Item::Process(_)) => "⚙\u{fe0e}".blue(),
			Some(Item::Sandbox(_)) => "□".yellow(),
			Some(Item::Tag(_)) => "#".green(),
			Some(Item::User(_)) => "@".cyan(),
			Some(Item::Value(value)) => match value {
				tg::Value::Object(object) => match object {
					tg::Object::Blob(_) => "▤".cyan(),
					tg::Object::Command(_) => "$".green(),
					tg::Object::Directory(_) => "▣".blue(),
					tg::Object::Error(_) => "!".red(),
					tg::Object::File(_) => "▧".cyan(),
					tg::Object::Graph(_) => "⑂".magenta(),
					tg::Object::Symlink(_) => "↗".cyan(),
				},
				tg::Value::Array(_) => "≡".yellow(),
				tg::Value::Map(_) => "∷".yellow(),
				tg::Value::Module(_) => "◆".magenta(),
				tg::Value::Bytes(_) => "%".cyan(),
				tg::Value::Mutation(_) => "∆".magenta(),
				tg::Value::Placeholder(_) => "?".yellow(),
				tg::Value::Secret(_) => "*".yellow(),
				tg::Value::Template(_) => "~".green(),
				tg::Value::String(_) => "S".green(),
				tg::Value::Number(_) => "N".blue(),
				tg::Value::Bool(_) => "◐".blue(),
				tg::Value::Null => "∅".dim(),
			},
		}
	}

	fn matches(&self, search: &Search) -> bool {
		let pattern = &search.pattern;
		pattern.is_match(self.title.as_bytes())
			|| self
				.label
				.as_ref()
				.is_some_and(|label| pattern.is_match(label.as_bytes()))
			|| self
				.process_id()
				.is_some_and(|id| pattern.is_match(id.to_string().as_bytes()))
	}

	fn line(&self, now: u128, selected: bool, show_icon: bool) -> Line<'static> {
		let mut line = Line::default();
		let mut style = Style::default();
		if show_icon {
			let icon = self.icon();
			style = icon.style;
			line.push_span(icon);
			line.push_span(" ");
		}
		if let Some(indicator) = self.indicator {
			let span = indicator.span(now);
			line.push_span(if selected { span.white() } else { span });
			line.push_span(" ");
		} else if self.is_process() && !(self.options.ancestors && self.options.inline) {
			line.push_span("  ");
		}
		if let Some(Item::Process(process)) = self.item.as_ref().map(|item| &item.node)
			&& process.cached() == Some(true)
		{
			line.push_span(tangram_cli_core::print::process::CACHE_HIT.yellow());
		}
		if let Some(label) = &self.label {
			line.push_span(format!("{}: ", label.replace(char::is_control, " ")).dim());
		}
		let title = self.title.replace(char::is_control, " ");
		if selected || self.is_process() {
			style = style.bold();
		}
		line.push_span(Span::styled(title, style));
		line
	}

	fn duration(&self) -> Option<String> {
		let start = self.started_at?;
		Some(format_duration(
			start,
			self.finished_at.unwrap_or_else(seconds),
		))
	}
}

impl Inline {
	pub(super) fn update(&mut self, tree: &Tree, columns: usize, rows: usize) {
		// Lay out the frame before opening any log streams.
		self.rows = tree.display().rows(columns, rows);

		// Keep the views that survived the redraw and drop the rest with their reads.
		let mut previous = std::mem::take(&mut self.logs);
		for row in &self.rows {
			let Some(source) = &row.log else { continue };
			let id = source.id().unwrap_right();
			self.logs.entry(id.clone()).or_insert_with(|| {
				previous
					.remove(id)
					.unwrap_or_else(|| InlineLog::new(tree, source))
			});
		}
	}

	pub(super) fn render(&self, columns: usize) -> String {
		let mut output = String::new();
		for row in &self.rows {
			let mut line;
			let line = if let Some(source) = &row.log {
				let log = &self.logs[source.id().unwrap_right()];
				let Some(text) = log.line.borrow().clone() else {
					continue;
				};
				line = row.line.clone();
				line.push_span(text.dim());
				&line
			} else {
				&row.line
			};
			if !output.is_empty() {
				output.push('\n');
			}
			write_line(&mut output, line, columns);
		}

		output
	}
}

impl InlineLog {
	fn new(tree: &Tree, process: &tg::Process) -> Self {
		let line = Rc::new(RefCell::new(None));
		let client = tree.client.clone();
		let limit = tree.selected.borrow().options.config.process_log_line_limit;
		let guard = tree.counter.guard();
		let process = process.clone();
		let latest = line.clone();
		let task = Task::spawn_local(move |_| async move {
			let _guard = guard;
			Self::read(&client, &process, limit, &latest).await.ok();
		});
		Self { line, _task: task }
	}

	async fn read(
		client: &tg::Client,
		process: &tg::Process,
		line_limit: usize,
		output: &RefCell<Option<String>>,
	) -> tg::Result<()> {
		let streams = log::streams(client, process).await?;
		if streams.is_empty() {
			return Ok(());
		}

		// Include the line ending when opening or reopening a view on a long log.
		let offset = line_limit.saturating_add(2).to_i64().unwrap_or(i64::MAX);
		let options = tg::process::stdio::read::Options {
			position: Some(std::io::SeekFrom::End(-offset)),
			streams,
			..Default::default()
		};
		let mut log = process
			.try_read_stdio_with_instance(client, options)
			.await?
			.ok_or_else(|| tg::error!("failed to get the process log"))?;

		// Retain only the latest line between frames.
		let mut line = Vec::new();
		while let Some(chunk) = log.try_next().await? {
			// Preserve a partial line across chunk boundaries and retain only the latest line.
			let mut latest = Vec::new();
			let mut updated = false;
			for segment in chunk.bytes.split_inclusive(|byte| *byte == b'\n') {
				let complete = segment.ends_with(b"\n");
				let segment = if complete {
					&segment[..segment.len() - 1]
				} else {
					segment
				};
				extend_process_log_line(&mut line, segment, line_limit);
				if complete {
					if line.last() == Some(&b'\r') {
						line.pop();
					}
					std::mem::swap(&mut latest, &mut line);
					line.clear();
				} else {
					latest.clear();
					latest.extend_from_slice(&line);
				}
				updated = true;
			}
			if !updated {
				continue;
			}
			let line = String::from_utf8_lossy_owned(latest);
			output.replace(Some(line.replace(char::is_control, " ")));
		}

		Ok(())
	}
}

impl UpdateCounter {
	fn new() -> Self {
		let watch = tokio::sync::watch::Sender::new(());
		Self {
			num_pending: Arc::new(AtomicU32::new(0)),
			watch,
		}
	}

	fn guard(&self) -> UpdateGuard {
		self.num_pending.fetch_add(1, Ordering::AcqRel);
		self.watch.send(()).ok();
		UpdateGuard {
			num_pending: self.num_pending.clone(),
			watch: self.watch.clone(),
		}
	}

	fn is_finished(&self) -> bool {
		self.num_pending.load(Ordering::Acquire) == 0
	}

	fn changed(&self) -> impl Future<Output = ()> + Send + Sync {
		let mut receiver = self.watch.subscribe();
		async move {
			receiver.changed().await.ok();
		}
	}
}

impl Tree {
	pub fn changed(&self) -> impl Future<Output = ()> + Send + Sync {
		self.counter.changed()
	}

	fn ancestors(node: &Rc<RefCell<Node>>) -> Vec<Rc<RefCell<Node>>> {
		let mut ancestors = vec![node.clone()];
		let mut node = node.clone();
		loop {
			let Some(parent) = node
				.borrow()
				.parent
				.clone()
				.and_then(|parent| parent.upgrade())
			else {
				break;
			};
			ancestors.push(parent.clone());
			node = parent;
		}
		ancestors
	}

	fn collapse(&mut self) {
		if matches!(self.selected.borrow().expanded, Some(true)) {
			let mut node = self.selected.borrow_mut();
			node.expansion = None;
			node.expansion_finished = false;
			node.children.clear();
			node.expanded.replace(false);
		} else {
			if Rc::ptr_eq(&self.selected, &self.roots.last().unwrap().node) {
				return;
			}
			let parent = self
				.selected
				.borrow()
				.parent
				.as_ref()
				.and_then(Weak::upgrade);
			if let Some(parent) = parent {
				let index = self
					.nodes()
					.iter()
					.position(|n| Rc::ptr_eq(n, &parent))
					.unwrap_or_default();
				self.scroll.0 = self.scroll.0.min(index);
				self.select(parent);
			}
		}
	}

	fn expand_enabled(item: &Item, options: &Options) -> bool {
		match item {
			Item::Group(_) => options.expand_groups,
			Item::Id(_) => options.ancestors,
			Item::Organization(_) => options.expand_organizations,
			Item::Process(_) => options.expand_processes,
			Item::Sandbox(_) => options.expand_sandboxes,
			Item::Tag(_) => options.expand_tags,
			Item::User(_) => options.expand_users,
			Item::Value(tg::Value::Object(_)) => options.expand_objects,
			Item::Value(_) => options.expand_values,
		}
	}

	fn expandable(item: &Item, options: &Options) -> bool {
		if options.ancestors {
			return Self::item_id(item).is_some();
		}
		matches!(
			item,
			Item::Group(_)
				| Item::Organization(_)
				| Item::Process(_)
				| Item::Sandbox(_)
				| Item::Tag(_)
				| Item::User(_)
				| Item::Value(
					tg::Value::Array(_)
						| tg::Value::Map(_)
						| tg::Value::Mutation(_)
						| tg::Value::Object(_)
						| tg::Value::Template(_),
				)
		)
	}

	fn item_id(item: &Item) -> Option<tg::Id> {
		match item {
			Item::Group(group) => Some(group.data.id.clone().into()),
			Item::Id(id) => Some(id.clone()),
			Item::Organization(organization) => Some(organization.data.id.clone().into()),
			Item::Process(process) => process.id().right().cloned().map(Into::into),
			Item::Sandbox(sandbox) => Some(sandbox.id().clone().into()),
			Item::Tag(tag) => Some(tag.id.clone().into()),
			Item::User(user) => Some(user.data.id.clone().into()),
			Item::Value(tg::Value::Object(object)) => Some(object.id().into()),
			Item::Value(_) => None,
		}
	}

	fn should_expand(
		item: &Item,
		options: &Options,
		expanded_nodes: &Rc<RefCell<HashSet<NodeID>>>,
	) -> bool {
		if !Self::expand_enabled(item, options) {
			return false;
		}
		let Some(id) = Self::item_id(item) else {
			return true;
		};

		expanded_nodes.borrow_mut().insert(NodeID(id))
	}

	fn create_node(
		client: &tg::Client,
		parent: &Rc<RefCell<Node>>,
		label: Option<String>,
		item: Option<tg::Named<Item>>,
	) -> Rc<RefCell<Node>> {
		let counter = parent.borrow().counter.clone();
		let depth = parent.borrow().depth + 1;
		let expanded_nodes = parent.borrow().expanded_nodes.clone();

		let options = parent.borrow().options.clone();
		let parent = Rc::downgrade(parent);
		let title = item
			.as_ref()
			.map_or_else(String::new, |item| Self::display_title(item, &options));
		let expand = options.depth.is_none_or(|max_depth| depth < max_depth)
			&& item
				.as_ref()
				.is_some_and(|item| Self::should_expand(&item.node, &options, &expanded_nodes));

		let expanded = item
			.as_ref()
			.filter(|item| Self::expandable(&item.node, &options))
			.map(|_| expand);

		let guard = Some(counter.guard());
		let node = Rc::new(RefCell::new(Node {
			auto_expanded: expand,
			children: Vec::new(),
			counter,
			depth,
			details: None,
			details_needed: false,
			expanded,
			expanded_nodes,
			expansion: None,
			expansion_finished: false,
			finished_at: None,
			guard,
			has_log: false,
			indicator: None,
			item,
			label,
			options,
			parent: Some(parent),
			started_at: None,
			status: None,
			subscription: None,
			title,
		}));
		node.borrow_mut().resume(client);

		node
	}

	fn display(&self) -> Display {
		let now = std::time::SystemTime::now()
			.duration_since(std::time::UNIX_EPOCH)
			.unwrap()
			.as_millis();
		Self::display_node(&self.roots.last().unwrap().node, now).unwrap()
	}

	pub fn is_finished(&self) -> bool {
		self.counter.is_finished()
	}

	pub fn has_process(&self) -> bool {
		self.roots.iter().any(|root| {
			root.node
				.borrow()
				.item
				.as_ref()
				.is_some_and(|item| matches!(&item.node, Item::Process(_)))
		})
	}

	fn display_node(node: &Rc<RefCell<Node>>, now: u128) -> Option<Display> {
		// Clear the guard.
		node.borrow_mut().guard.take();

		// Skip nodes beyond the maximum depth.
		let depth = node.borrow().depth;
		let max_depth = node.borrow().options.depth;
		if node.borrow().empty_group() || max_depth.is_some_and(|max_depth| depth > max_depth) {
			return None;
		}

		// Recurse over the children.
		let descend = !matches!(node.borrow().expanded, Some(false))
			&& max_depth.is_none_or(|max_depth| depth < max_depth);
		let children: Vec<Display> = if descend {
			node.borrow()
				.children
				.iter()
				.filter_map(|node| Self::display_node(node, now))
				.collect()
		} else {
			Vec::new()
		};

		let node = node.borrow();
		let mut priority = match node.indicator {
			Some(Indicator::Failed | Indicator::Canceled | Indicator::Error) => 3,
			Some(Indicator::Queued | Indicator::Started) => 2,
			_ => 1,
		};
		for child in &children {
			priority = priority.max(child.priority);
		}
		if !node.options.ancestors
			&& node.options.collapse_process_children
			&& node.parent.is_some()
			&& priority == 1
			&& matches!(node.indicator, Some(Indicator::Succeeded))
		{
			return None;
		}

		// Render only the titles and branches in a plain tree.
		if node.options.style == Some(print::Style::Plain) {
			let title = Line::raw(node.title.replace(char::is_control, " "));
			return Some(Display {
				children,
				log: None,
				priority,
				title,
			});
		}

		// Include the process details in a pretty tree or a progress display.
		let mut title = node.line(now, false, node.options.style == Some(print::Style::Pretty));
		if !node.options.graph
			&& let Some(duration) = node.duration()
		{
			title.push_span(format!(" {duration}").dim());
		}
		let log = if node.has_log
			&& node.options.inline
			&& !node.options.graph
			&& node.expanded == Some(true)
			&& matches!(node.indicator, Some(Indicator::Started | Indicator::Failed))
		{
			node.process().cloned()
		} else {
			None
		};
		Some(Display {
			children,
			log,
			priority,
			title,
		})
	}

	fn down(&mut self) {
		let nodes = self.nodes();
		let index = nodes
			.iter()
			.position(|node| Rc::ptr_eq(node, &self.selected))
			.unwrap();
		let index = (index + 1).min(nodes.len() - 1);
		self.select(nodes[index].clone());
		self.clamp_scroll(index);
	}

	fn clamp_scroll(&mut self, index: usize) {
		let height = self.rect.map_or(0, |rect| rect.height.to_usize().unwrap());
		if height == 0 {
			self.scroll.0 = index;
			return;
		}
		if index >= self.scroll.0 + height {
			self.scroll.0 = index.saturating_sub(height.saturating_sub(1));
		}
		if index < self.scroll.0 {
			self.scroll.0 = index;
		}
	}

	fn scroll_down(&mut self) {
		let nodes = self.nodes();
		let height = self.rect.map_or(0, |r| r.height.to_usize().unwrap());
		let max = nodes.len().saturating_sub(height);
		self.scroll.0 = (self.scroll.0 + 1).min(max);
	}

	fn scroll_up(&mut self) {
		self.scroll.0 = self.scroll.0.saturating_sub(1);
	}

	fn scroll_left(&mut self) {
		self.scroll.1 = self.scroll.1.saturating_sub(1);
	}

	fn scroll_right(&mut self) {
		let width = self.rect.map_or(0, |r| r.width.to_usize().unwrap());
		let max = self.num_rendered_columns.saturating_sub(width);
		self.scroll.1 = (self.scroll.1 + 1).min(max);
	}

	pub(crate) fn expand(&mut self) {
		let mut node = self.selected.borrow_mut();
		if node.expanded == Some(false) && node.options.depth.is_none_or(|max| node.depth < max) {
			node.expand(&self.client);
		}
	}

	async fn expand_ancestors(
		client: &tg::Client,
		counter: &UpdateCounter,
		item: &Item,
		options: &Options,
		after: Option<tg::Id>,
		sender: &NodeUpdateSender,
	) -> tg::Result<()> {
		let Some(id) = Self::item_id(item) else {
			return Ok(());
		};
		let location = options
			.location
			.clone()
			.unwrap_or_else(|| tg::Location::Local(tg::location::Local::default()));
		let mut arg = tg::ancestors::Arg {
			after: after.into_iter().collect(),
			depth: Some(1),
			location: Some(location.clone().into()),
			..Default::default()
		};
		loop {
			// Load one page of immediate parents in index order.
			let page = client.ancestors(&id, arg.clone()).await?;
			let location = &location;
			let items = futures::stream::iter(page.paths)
				.map(|mut path| async move {
					let parent = path
						.pop()
						.ok_or_else(|| tg::error!("expected an ancestor"))?;
					let options = tg::referent::Options {
						location: Some(location.clone()),
						..Default::default()
					};
					let referent = tg::Referent::new(tg::referent::Node::Id(parent), options);
					Item::from_referent(client, referent, true).await
				})
				.buffered(16)
				.try_collect::<Vec<_>>()
				.await?;

			// Apply the page before marking the expansion complete.
			let guard = counter.guard();
			let client = client.clone();
			let update = move |node: Rc<RefCell<Node>>| {
				for item in items {
					let child = Self::create_node(&client, &node, None, Some(item));
					node.borrow_mut().children.push(child);
				}
				node.borrow_mut().guard.replace(guard);
			};
			if sender.send(Box::new(update)).is_err() {
				break;
			}
			let Some(next) = page.next else {
				break;
			};
			arg.after = next;
		}
		Ok(())
	}

	async fn expand_array(
		client: &tg::Client,
		array: tg::value::Array,
		update_sender: NodeUpdateSender,
		guard: UpdateGuard,
	) -> tg::Result<()> {
		let client = client.clone();
		let update = move |node: Rc<RefCell<Node>>| {
			for value in array {
				let item = tg::Named::with_node(Item::Value(value));
				let child = Self::create_node(&client, &node, None, Some(item));
				node.borrow_mut().children.push(child);
			}
			node.borrow_mut().guard.replace(guard);
		};
		update_sender.send(Box::new(update)).ok();
		Ok(())
	}

	async fn expand_blob(
		client: &tg::Client,
		blob: tg::Blob,
		update_sender: NodeUpdateSender,
		guard: UpdateGuard,
	) -> tg::Result<()> {
		let children = match blob.load_with_instance(client).await?.as_ref() {
			tg::blob::Object::Leaf(_) => {
				return Ok(());
			},
			tg::blob::Object::Branch(branch) => branch
				.children
				.iter()
				.map(|child| child.blob.clone().into())
				.collect(),
		};
		let metadata = get_object_metadata_as_value(client, blob.clone()).await?;

		blob.unload();
		let client = client.clone();
		let value = tg::Value::Array(children);
		let update = move |node: Rc<RefCell<Node>>| {
			let item = tg::Named::with_node(Item::Value(value));
			let child = Self::create_node(&client, &node, Some("children".to_owned()), Some(item));
			node.borrow_mut().children.push(child);
			if node.borrow().options.expand_metadata {
				let metadata = Self::create_node(
					&client,
					&node,
					Some("metadata".to_owned()),
					Some(tg::Named::with_node(Item::Value(metadata))),
				);
				node.borrow_mut().children.push(metadata);
			}
			node.borrow_mut().guard.replace(guard);
		};
		update_sender.send(Box::new(update)).ok();

		Ok(())
	}

	async fn expand_command(
		client: &tg::Client,
		command: tg::Command,
		update_sender: NodeUpdateSender,
		guard: UpdateGuard,
	) -> tg::Result<()> {
		let object = command.object_with_instance(client).await?;
		let metadata = if command.state().stored() {
			get_object_metadata_as_value(client, command.clone()).await?
		} else {
			tg::Value::Null
		};
		command.unload();

		// Send the update.
		let client = client.clone();
		let update = move |node: Rc<RefCell<Node>>| {
			let children = command_fields(&object, node.borrow().options.inline);
			for (name, child) in children {
				let item = tg::Named::with_node(Item::Value(child));
				let child = Self::create_node(&client, &node, Some(name), Some(item));
				node.borrow_mut().children.push(child);
			}
			if node.borrow().options.expand_metadata {
				let metadata = Self::create_node(
					&client,
					&node,
					Some("metadata".to_owned()),
					Some(tg::Named::with_node(Item::Value(metadata))),
				);
				node.borrow_mut().children.push(metadata);
			}
			node.borrow_mut().guard.replace(guard);
		};
		update_sender.send(Box::new(update)).ok();
		Ok(())
	}

	async fn expand_error(
		client: &tg::Client,
		error: tg::Error,
		update_sender: NodeUpdateSender,
		guard: UpdateGuard,
	) -> tg::Result<()> {
		let object = error.object_with_instance(client).await?;
		let mut children = Vec::new();

		// Add message if present.
		if let Some(message) = &object.message {
			children.push(("message".to_owned(), tg::Value::String(message.clone())));
		}

		// Add code if present.
		if let Some(code) = &object.code {
			children.push(("code".to_owned(), tg::Value::String(code.to_string())));
		}

		// Add source error if present.
		if let Some(source) = &object.source {
			let source_error: tg::Error = match &source.node {
				tg::Either::Left(object) => tg::Error::with_object(object.as_ref().clone()),
				tg::Either::Right(client) => client.as_ref().clone(),
			};
			children.push(("source".to_owned(), tg::Value::Object(source_error.into())));
		}

		// Add location if present.
		if let Some(location) = &object.location {
			let mut map = BTreeMap::new();
			if let Some(symbol) = &location.symbol {
				map.insert("symbol".to_owned(), tg::Value::String(symbol.clone()));
			}
			match &location.file {
				tg::error::File::Internal(path) => {
					map.insert(
						"file".to_owned(),
						tg::Value::String(path.to_string_lossy().to_string()),
					);
				},
				tg::error::File::Module(module) => {
					let source = match module.referent.node.clone() {
						tg::module::Source::Edge(edge) => {
							let object = match edge {
								tg::graph::Edge::Index(_) => {
									return Err(tg::error!("missing graph"));
								},
								tg::graph::Edge::Pointer(pointer) => {
									pointer.get_with_instance(client).await?.into()
								},
								tg::graph::Edge::Object(object) => object,
							};
							tg::Value::Object(object)
						},
						tg::module::Source::Path(path) => {
							tg::Value::String(path.to_string_lossy().into_owned())
						},
					};
					let mut module_map = BTreeMap::new();
					module_map.insert(
						"kind".to_owned(),
						tg::Value::String(module.kind.to_string()),
					);
					module_map.insert("source".to_owned(), source);
					map.insert("file".to_owned(), tg::Value::Map(module_map));
				},
			}
			let range_str = format!(
				"{}:{}-{}:{}",
				location.range.start.line,
				location.range.start.character,
				location.range.end.line,
				location.range.end.character
			);
			map.insert("range".to_owned(), tg::Value::String(range_str));
			children.push(("location".to_owned(), tg::Value::Map(map)));
		}

		// Add stack if present.
		if let Some(stack) = &object.stack {
			let stack_array: Vec<tg::Value> = stack
				.iter()
				.map(|loc| {
					let mut map = BTreeMap::new();
					if let Some(symbol) = &loc.symbol {
						map.insert("symbol".to_owned(), tg::Value::String(symbol.clone()));
					}
					match &loc.file {
						tg::error::File::Internal(path) => {
							map.insert(
								"file".to_owned(),
								tg::Value::String(path.to_string_lossy().to_string()),
							);
						},
						tg::error::File::Module(module) => {
							map.insert(
								"file".to_owned(),
								tg::Value::String(format!("{}", module.kind)),
							);
						},
					}
					let range_str = format!(
						"{}:{}-{}:{}",
						loc.range.start.line,
						loc.range.start.character,
						loc.range.end.line,
						loc.range.end.character
					);
					map.insert("range".to_owned(), tg::Value::String(range_str));
					tg::Value::Map(map)
				})
				.collect();
			children.push(("stack".to_owned(), tg::Value::Array(stack_array)));
		}

		// Add values if non-empty.
		if !object.values.is_empty() {
			let values_map: BTreeMap<String, tg::Value> = object
				.values
				.iter()
				.map(|(k, v)| (k.clone(), tg::Value::String(v.clone())))
				.collect();
			children.push(("values".to_owned(), tg::Value::Map(values_map)));
		}

		// Add diagnostics if present.
		if let Some(diagnostics) = &object.diagnostics {
			let diagnostics_array: Vec<tg::Value> = diagnostics
				.iter()
				.map(|diag| {
					let mut map = BTreeMap::new();
					if let Some(location) = &diag.location {
						let mut loc_map = BTreeMap::new();
						match &location.module.referent.node {
							tg::module::Source::Edge(_) => {
								loc_map.insert(
									"module".to_owned(),
									tg::Value::String("(graph)".to_owned()),
								);
							},
							tg::module::Source::Path(path) => {
								loc_map.insert(
									"module".to_owned(),
									tg::Value::String(path.to_string_lossy().into_owned()),
								);
							},
						}
						let range_str = format!(
							"{}:{}-{}:{}",
							location.range.start.line,
							location.range.start.character,
							location.range.end.line,
							location.range.end.character
						);
						loc_map.insert("range".to_owned(), tg::Value::String(range_str));
						map.insert("location".to_owned(), tg::Value::Map(loc_map));
					}
					map.insert(
						"severity".to_owned(),
						tg::Value::String(diag.severity.to_string()),
					);
					map.insert(
						"message".to_owned(),
						tg::Value::String(diag.message.clone()),
					);
					tg::Value::Map(map)
				})
				.collect();
			children.push((
				"diagnostics".to_owned(),
				tg::Value::Array(diagnostics_array),
			));
		}

		let metadata = get_object_metadata_as_value(client, error.clone()).await?;
		error.unload();

		// Send the update.
		let client = client.clone();
		let update = move |node: Rc<RefCell<Node>>| {
			for (name, child) in children {
				let item = tg::Named::with_node(Item::Value(child));
				let child = Self::create_node(&client, &node, Some(name), Some(item));
				node.borrow_mut().children.push(child);
			}
			if node.borrow().options.expand_metadata {
				let metadata = Self::create_node(
					&client,
					&node,
					Some("metadata".to_owned()),
					Some(tg::Named::with_node(Item::Value(metadata))),
				);
				node.borrow_mut().children.push(metadata);
			}
			node.borrow_mut().guard.replace(guard);
		};
		update_sender.send(Box::new(update)).ok();
		Ok(())
	}

	async fn expand_directory(
		client: &tg::Client,
		directory: tg::Directory,
		update_sender: NodeUpdateSender,
		guard: UpdateGuard,
	) -> tg::Result<()> {
		let object = directory.object_with_instance(client).await?;
		let children: Vec<_> = match object.as_ref() {
			tg::directory::Object::Pointer(pointer) => [
				(
					"graph".to_owned(),
					tg::Value::Object(pointer.graph.clone().into()),
				),
				(
					"index".to_owned(),
					tg::Value::Number(pointer.index.to_f64().unwrap()),
				),
				(
					"kind".to_owned(),
					tg::Value::String(pointer.kind.to_string()),
				),
			]
			.into_iter()
			.collect(),
			tg::directory::Object::Node(node) => match node {
				tg::graph::Directory::Leaf(leaf) => {
					let entries = leaf
						.entries
						.clone()
						.into_iter()
						.map(async |(name, artifact)| {
							let artifact = match artifact {
								tg::graph::Edge::Index(_) => {
									return Err(tg::error!("missing graph"));
								},
								tg::graph::Edge::Pointer(pointer) => {
									pointer.get_with_instance(client).await?
								},
								tg::graph::Edge::Object(artifact) => artifact,
							};
							Ok::<_, tg::Error>((name, artifact.into()))
						})
						.collect::<FuturesUnordered<_>>()
						.try_collect()
						.await?;
					[("entries".to_owned(), tg::Value::Map(entries))]
						.into_iter()
						.collect()
				},
				tg::graph::Directory::Branch(branch) => {
					let children = branch
						.children
						.clone()
						.into_iter()
						.enumerate()
						.map(async |(i, child)| {
							let directory: tg::Object = match child.directory {
								tg::graph::Edge::Index(_) => {
									return Err(tg::error!("missing graph"));
								},
								tg::graph::Edge::Pointer(pointer) => {
									pointer.get_with_instance(client).await?.into()
								},
								tg::graph::Edge::Object(directory) => directory.into(),
							};
							let child_map: BTreeMap<String, tg::Value> = [
								("directory".to_owned(), directory.into()),
								(
									"count".to_owned(),
									tg::Value::Number(child.count.to_f64().unwrap()),
								),
								("last".to_owned(), tg::Value::String(child.last)),
							]
							.into_iter()
							.collect();
							Ok::<_, tg::Error>((i.to_string(), tg::Value::Map(child_map)))
						})
						.collect::<FuturesUnordered<_>>()
						.try_collect()
						.await?;
					[("children".to_owned(), tg::Value::Map(children))]
						.into_iter()
						.collect()
				},
			},
		};
		let metadata = get_object_metadata_as_value(client, directory.clone()).await?;
		directory.unload();

		// Send the update.
		let client = client.clone();
		let update = move |node: Rc<RefCell<Node>>| {
			for (name, child) in children {
				let item = tg::Named::with_node(Item::Value(child));
				let child = Self::create_node(&client, &node, Some(name), Some(item));
				node.borrow_mut().children.push(child);
			}
			if node.borrow().options.expand_metadata {
				let metadata = Self::create_node(
					&client,
					&node,
					Some("metadata".to_owned()),
					Some(tg::Named::with_node(Item::Value(metadata))),
				);
				node.borrow_mut().children.push(metadata);
			}
			node.borrow_mut().guard.replace(guard);
		};
		update_sender.send(Box::new(update)).ok();
		Ok(())
	}

	async fn expand_file(
		client: &tg::Client,
		file: tg::File,
		update_sender: NodeUpdateSender,
		guard: UpdateGuard,
	) -> tg::Result<()> {
		let object = file.object_with_instance(client).await?;

		let children = match object.as_ref() {
			tg::file::Object::Pointer(pointer) => [
				(
					"graph".to_owned(),
					tg::Value::Object(pointer.graph.clone().into()),
				),
				(
					"index".to_owned(),
					tg::Value::Number(pointer.index.to_f64().unwrap()),
				),
				(
					"kind".to_owned(),
					tg::Value::String(pointer.kind.to_string()),
				),
			]
			.into_iter()
			.collect(),
			tg::file::Object::Node(node) => {
				let mut children = Vec::with_capacity(3);
				children.push((
					"contents".to_owned(),
					tg::Value::Object(node.contents.clone().into()),
				));
				if node.executable {
					children.push(("executable".to_owned(), tg::Value::Bool(node.executable)));
				}
				let dependencies: BTreeMap<String, tg::Value> = node
					.dependencies
					.clone()
					.into_iter()
					.map(async |(reference, option)| {
						let mut map = BTreeMap::new();
						let Some(dependency) = option else {
							return Ok::<_, tg::Error>((
								reference.clone().to_string(),
								tg::Value::Null,
							));
						};
						if let Some(edge) = dependency.0.node() {
							let node = match edge {
								tg::graph::Edge::Index(_) => {
									return Err(tg::error!("missing graph"));
								},
								tg::graph::Edge::Pointer(pointer) => {
									pointer.get_with_instance(client).await?.into()
								},
								tg::graph::Edge::Object(object) => object.clone(),
							};
							map.insert("node".into(), tg::Value::Object(node));
						} else {
							map.insert("node".into(), tg::Value::Null);
						}
						if let Some(id) = &dependency.0.options.id {
							map.insert("id".to_owned(), tg::Value::String(id.to_string()));
						}
						if let Some(name) = &dependency.0.options.name {
							map.insert("name".to_owned(), tg::Value::String(name.clone()));
						}
						if let Some(path) = &dependency.0.options.path {
							map.insert(
								"path".to_owned(),
								tg::Value::String(path.to_string_lossy().to_string()),
							);
						}
						if let Some(store) = &dependency.0.options.store {
							map.insert("store".to_owned(), tg::Value::String(store.to_string()));
						}
						if let Some(tag) = &dependency.0.options.tag {
							map.insert("tag".to_owned(), tg::Value::String(tag.to_string()));
						}
						Ok::<_, tg::Error>((reference.clone().to_string(), tg::Value::Map(map)))
					})
					.collect::<FuturesUnordered<_>>()
					.try_collect()
					.await?;
				if !dependencies.is_empty() {
					children.push(("dependencies".to_owned(), tg::Value::Map(dependencies)));
				}
				children
			},
		};
		let metadata = get_object_metadata_as_value(client, file.clone()).await?;
		file.unload();

		// Send the update.
		let client = client.clone();
		let update = move |node: Rc<RefCell<Node>>| {
			node.borrow_mut().guard.replace(guard);
			for (name, child) in children {
				let item = tg::Named::with_node(Item::Value(child));
				let child = Self::create_node(&client, &node, Some(name), Some(item));
				node.borrow_mut().children.push(child);
			}
			if node.borrow().options.expand_metadata {
				let metadata = Self::create_node(
					&client,
					&node,
					Some("metadata".to_owned()),
					Some(tg::Named::with_node(Item::Value(metadata))),
				);
				node.borrow_mut().children.push(metadata);
			}
		};
		update_sender.send(Box::new(update)).ok();
		Ok(())
	}

	async fn expand_graph(
		client: &tg::Client,
		graph: tg::Graph,
		update_sender: NodeUpdateSender,
		guard: UpdateGuard,
	) -> tg::Result<()> {
		// Get the graph nodes and metadata, then unload the object immediately.
		let nodes = graph.nodes_with_instance(client).await?;
		let metadata = get_object_metadata_as_value(client, graph.clone()).await?;
		graph.unload();

		// Convert nodes to tg::Value::Maps
		let nodes = nodes
			.into_iter()
			.map(async |node| {
				let mut map = BTreeMap::new();
				map.insert(
					"kind".to_owned(),
					tg::Value::String(node.kind().to_string()),
				);
				match node {
					tg::graph::Node::Directory(directory) => match directory {
						tg::graph::Directory::Leaf(leaf) => {
							let entries = leaf
								.entries
								.into_iter()
								.map(async |(name, edge)| {
									let value: tg::Object = match edge {
										tg::graph::Edge::Index(index) => {
											graph.get_with_instance(client, index).await?.into()
										},
										tg::graph::Edge::Pointer(pointer) => {
											pointer.get_with_instance(client).await?.into()
										},
										tg::graph::Edge::Object(artifact) => artifact.into(),
									};
									Ok::<_, tg::Error>((name, tg::Value::Object(value)))
								})
								.collect::<FuturesUnordered<_>>()
								.try_collect()
								.await?;
							map.insert("entries".into(), tg::Value::Map(entries));
						},
						tg::graph::Directory::Branch(branch) => {
							let children = branch
								.children
								.into_iter()
								.enumerate()
								.map(async |(i, child)| {
									let directory: tg::Object = match child.directory {
										tg::graph::Edge::Index(index) => {
											graph.get_with_instance(client, index).await?.into()
										},
										tg::graph::Edge::Pointer(pointer) => {
											pointer.get_with_instance(client).await?.into()
										},
										tg::graph::Edge::Object(directory) => directory.into(),
									};
									let child_map: BTreeMap<String, tg::Value> = [
										("directory".to_owned(), directory.into()),
										(
											"count".to_owned(),
											tg::Value::Number(child.count.to_f64().unwrap()),
										),
										("last".to_owned(), tg::Value::String(child.last)),
									]
									.into_iter()
									.collect();
									Ok::<_, tg::Error>((i.to_string(), tg::Value::Map(child_map)))
								})
								.collect::<FuturesUnordered<_>>()
								.try_collect()
								.await?;
							map.insert("children".into(), tg::Value::Map(children));
						},
					},
					tg::graph::Node::File(file) => {
						map.insert("contents".into(), tg::Value::Object(file.contents.into()));
						if file.executable {
							map.insert("executable".into(), file.executable.into());
						}
						let dependencies: BTreeMap<String, tg::Value> = file
							.dependencies
							.into_iter()
							.map(async |(reference, option)| {
								let Some(dependency) = option else {
									return Ok::<_, tg::Error>((
										reference.clone().to_string(),
										tg::Value::Null,
									));
								};
								let mut map = BTreeMap::new();
								if let Some(edge) = dependency.0.node() {
									let node = match edge {
										tg::graph::Edge::Index(index) => {
											graph.get_with_instance(client, *index).await?.into()
										},
										tg::graph::Edge::Pointer(pointer) => {
											pointer.clone().get_with_instance(client).await?.into()
										},
										tg::graph::Edge::Object(object) => object.clone(),
									};
									map.insert("node".into(), tg::Value::Object(node));
								} else {
									map.insert("node".into(), tg::Value::Null);
								}
								if let Some(id) = &dependency.0.options.id {
									map.insert("id".to_owned(), tg::Value::String(id.to_string()));
								}
								if let Some(name) = &dependency.0.options.name {
									map.insert("name".to_owned(), tg::Value::String(name.clone()));
								}
								if let Some(path) = &dependency.0.options.path {
									map.insert(
										"path".to_owned(),
										tg::Value::String(path.to_string_lossy().to_string()),
									);
								}
								if let Some(store) = &dependency.0.options.store {
									map.insert(
										"store".to_owned(),
										tg::Value::String(store.to_string()),
									);
								}
								if let Some(tag) = &dependency.0.options.tag {
									map.insert(
										"tag".to_owned(),
										tg::Value::String(tag.to_string()),
									);
								}
								Ok::<_, tg::Error>((
									reference.clone().to_string(),
									tg::Value::Map(map),
								))
							})
							.collect::<FuturesUnordered<_>>()
							.try_collect()
							.await?;
						if !dependencies.is_empty() {
							map.insert("dependencies".into(), tg::Value::Map(dependencies));
						}
					},
					tg::graph::Node::Symlink(symlink) => {
						if let Some(artifact) = symlink.artifact {
							let artifact = match artifact {
								tg::graph::Edge::Index(index) => {
									graph.get_with_instance(client, index).await?.into()
								},
								tg::graph::Edge::Pointer(pointer) => {
									pointer.get_with_instance(client).await?.into()
								},
								tg::graph::Edge::Object(object) => object.into(),
							};
							map.insert("artifact".to_owned(), tg::Value::Object(artifact));
						}
						if let Some(path) = symlink.path {
							let path = path.to_string_lossy().to_string();
							map.insert("path".into(), tg::Value::String(path));
						}
					},
				}
				Ok::<_, tg::Error>(tg::Value::Map(map))
			})
			.collect::<FuturesUnordered<_>>()
			.try_collect()
			.await?;

		// Convert to a value and send the update.
		let client = client.clone();
		let value = tg::Value::Array(nodes);
		let update = move |node: Rc<RefCell<Node>>| {
			node.borrow_mut().guard.replace(guard);
			let item = tg::Named::with_node(Item::Value(value));
			let child = Self::create_node(&client, &node, Some("nodes".to_owned()), Some(item));
			node.borrow_mut().children.push(child);
			if node.borrow().options.expand_metadata {
				let metadata = Self::create_node(
					&client,
					&node,
					Some("metadata".to_owned()),
					Some(tg::Named::with_node(Item::Value(metadata))),
				);
				node.borrow_mut().children.push(metadata);
			}
		};
		update_sender.send(Box::new(update)).ok();
		Ok(())
	}

	async fn expand_map(
		client: &tg::Client,
		map: tg::value::Map,
		update_sender: NodeUpdateSender,
		guard: UpdateGuard,
	) -> tg::Result<()> {
		let client = client.clone();
		let update = move |node: Rc<RefCell<Node>>| {
			node.borrow_mut().guard.replace(guard);
			for (name, value) in map {
				let item = tg::Named::with_node(Item::Value(value));
				let child = Self::create_node(&client, &node, Some(name), Some(item));
				node.borrow_mut().children.push(child);
			}
		};
		update_sender.send(Box::new(update)).ok();
		Ok(())
	}

	async fn expand_mutation(
		client: &tg::Client,
		value: tg::Mutation,
		update_sender: NodeUpdateSender,
		guard: UpdateGuard,
	) -> tg::Result<()> {
		let children: Vec<_> = match value {
			tg::Mutation::Append { values } => [
				("kind".to_owned(), tg::Value::String("append".to_owned())),
				("values".to_owned(), tg::Value::Array(values)),
			]
			.into_iter()
			.collect(),
			tg::Mutation::Prefix {
				separator,
				template,
			} => {
				let mut children = Vec::new();
				children.push(("kind".to_owned(), tg::Value::String("prefix".to_owned())));
				if let Some(separator) = separator {
					children.push(("separator".to_owned(), tg::Value::String(separator)));
				}
				children.push(("template".to_owned(), tg::Value::Template(template)));
				children
			},
			tg::Mutation::Prepend { values } => [
				("kind".to_owned(), tg::Value::String("prepend".to_owned())),
				("values".to_owned(), tg::Value::Array(values)),
			]
			.into_iter()
			.collect(),
			tg::Mutation::Set { value } => [
				("kind".to_owned(), tg::Value::String("set".to_owned())),
				("value".to_owned(), *value),
			]
			.into_iter()
			.collect(),
			tg::Mutation::SetIfUnset { value } => [
				(
					"kind".to_owned(),
					tg::Value::String("set_if_unset".to_owned()),
				),
				("value".to_owned(), *value),
			]
			.into_iter()
			.collect(),
			tg::Mutation::Suffix {
				separator,
				template,
			} => {
				let mut children = Vec::new();
				children.push(("kind".to_owned(), tg::Value::String("suffix".to_owned())));
				if let Some(separator) = separator {
					children.push(("separator".to_owned(), tg::Value::String(separator)));
				}
				children.push(("template".to_owned(), tg::Value::Template(template)));
				children
			},
			tg::Mutation::Merge { value } => [
				("kind".to_owned(), tg::Value::String("merge".to_owned())),
				("value".to_owned(), tg::Value::Map(value)),
			]
			.into_iter()
			.collect(),
			tg::Mutation::Unset => [("kind".to_owned(), tg::Value::String("unset".to_owned()))]
				.into_iter()
				.collect(),
		};

		let client = client.clone();
		let update = move |node: Rc<RefCell<Node>>| {
			node.borrow_mut().guard.replace(guard);
			for (name, child) in children {
				let item = tg::Named::with_node(Item::Value(child));
				let child = Self::create_node(&client, &node, Some(name), Some(item));
				node.borrow_mut().children.push(child);
			}
		};
		update_sender.send(Box::new(update)).ok();
		Ok(())
	}

	async fn expand_object(
		client: &tg::Client,
		object: tg::Object,
		update_sender: NodeUpdateSender,
		guard: UpdateGuard,
	) -> tg::Result<()> {
		match object {
			tg::Object::Blob(blob) => {
				Self::expand_blob(client, blob, update_sender, guard).await?;
			},
			tg::Object::Directory(directory) => {
				Self::expand_directory(client, directory, update_sender, guard).await?;
			},
			tg::Object::File(file) => {
				Self::expand_file(client, file, update_sender, guard).await?;
			},
			tg::Object::Symlink(symlink) => {
				Self::expand_symlink(client, symlink, update_sender, guard).await?;
			},
			tg::Object::Graph(graph) => {
				Self::expand_graph(client, graph, update_sender, guard).await?;
			},
			tg::Object::Command(command) => {
				Self::expand_command(client, command, update_sender, guard).await?;
			},
			tg::Object::Error(error) => {
				Self::expand_error(client, error, update_sender, guard).await?;
			},
		}
		Ok(())
	}

	async fn expand_parent(
		client: &tg::Client,
		counter: UpdateCounter,
		location: Option<tg::location::Arg>,
		parent: &tg::Id,
		update_sender: NodeUpdateSender,
	) -> tg::Result<()> {
		// List the direct child groups and tags.
		let arg = tg::list::Arg {
			cached: false,
			cursor: None,
			groups: true,
			limit: None,
			location,
			node: Some(parent.clone()),
			organizations: false,
			recursive: false,
			reverse: false,
			secrets: false,
			tags: true,
			time_to_live: tg::response::TimeToLive::default(),
			users: false,
		};
		let output = client
			.list_all(arg)
			.await
			.map_err(|error| tg::error!(!error, %parent, "failed to list the items"))?;

		// Get the children of this group.
		let mut children = output
			.items
			.into_iter()
			.filter_map(|item| {
				let tg::list::Item {
					id,
					location,
					parent,
					specifier,
					target,
				} = item;
				let name = specifier.name().to_owned();

				match id.kind() {
					tg::id::Kind::Group => {
						let id = id.try_into().ok()?;
						let group = tg::group::Data {
							id,
							name,
							parent,
							specifier,
						};
						let group = tg::group::get::Output {
							data: group,
							location,
						};
						Some(tg::Named::with_node(Item::Group(group)))
					},
					tg::id::Kind::Tag => {
						let id = id.try_into().ok()?;
						let target = target?;
						let target = match target {
							tg::Either::Left(id) => {
								tg::tag::Target::Object(tg::Object::with_id(id))
							},
							tg::Either::Right(id) => {
								let options = tg::process::Options {
									location: location.clone().map(Into::into),
									..Default::default()
								};
								tg::tag::Target::Process(tg::Process::new(id, options))
							},
						};
						let tag = tg::Tag {
							id,
							target,
							location,
							name,
							parent,
							specifier,
						};
						Some(tg::Named::with_node(Item::Tag(tag)))
					},
					_ => None,
				}
			})
			.collect::<Vec<_>>();
		children.sort_by(|a, b| Self::item_title(a).cmp(&Self::item_title(b)));
		let guard = counter.guard();
		let client = client.clone();
		let update = move |node: Rc<RefCell<Node>>| {
			let children = children
				.into_iter()
				.map(|item| Self::create_node(&client, &node, None, Some(item)))
				.collect();
			node.borrow_mut().children = children;
			node.borrow_mut().guard.replace(guard);
		};
		update_sender.send(Box::new(update)).ok();

		Ok(())
	}

	async fn expand_sandbox(
		client: &tg::Client,
		counter: UpdateCounter,
		sandbox: &tg::Sandbox,
		position: u64,
		update_sender: NodeUpdateSender,
	) -> tg::Result<()> {
		let options = tg::sandbox::processes::get::Options {
			position: Some(std::io::SeekFrom::Start(position)),
			..Default::default()
		};
		let processes = sandbox.processes_with_instance(client, options).await?;
		let mut processes = pin!(processes);
		while let Some(process) = processes.try_next().await? {
			let guard = counter.guard();
			let client = client.clone();
			let update = move |node: Rc<RefCell<Node>>| {
				let name = process.name().clone();
				let process = tg::Named::new(Item::Process(process), name);
				let child = Self::create_node(&client, &node, None, Some(process));
				node.borrow_mut().children.push(child);
				node.borrow_mut().guard.replace(guard);
			};
			update_sender.send(Box::new(update)).ok();
		}

		Ok(())
	}

	async fn expand_tag(
		client: &tg::Client,
		counter: UpdateCounter,
		tag: &tg::Tag,
		update_sender: NodeUpdateSender,
	) -> tg::Result<()> {
		// Resolve the tag to acquire access to its target.
		let location = tag.location.clone().map(Into::into);

		let options = tg::reference::Options {
			follow: true,
			location: location.clone(),
			..tg::reference::Options::default()
		};
		let reference = tg::Reference::new(
			tg::reference::Node::Specifier(tag.specifier.clone().into()),
			options,
			None,
		);
		let referent = reference.resolve_with_instance(client).await?;
		let tg::Referent {
			node: item,
			options,
		} = referent;
		let item = match item {
			tg::referent::Node::Id(id) if id.kind().is_object() => {
				let id = id.try_into()?;
				let object = tg::Object::with_id_and_ancestors(id, &options.ancestors);
				Item::Value(object.into())
			},
			tg::referent::Node::Id(id) if matches!(id.kind(), tg::id::Kind::Process) => {
				let id = id.try_into()?;
				let referent = tg::Referent::new(id, options.clone());
				let process = tg::Process::with_referent(referent);
				Item::Process(process)
			},
			tg::referent::Node::Id(id) => {
				return Err(tg::error!(%id, "expected an object or a process"));
			},
			tg::referent::Node::Pointer(pointer) => {
				let graph = pointer.graph.clone();
				let graph = tg::Graph::with_id_and_ancestors(graph, &options.ancestors);
				Item::Value(tg::Object::from(graph).into())
			},
		};
		let item = tg::Named::new(item, options.into());
		let guard = counter.guard();
		let client = client.clone();
		let update = move |node: Rc<RefCell<Node>>| {
			let child = Self::create_node(&client, &node, Some("target".to_owned()), Some(item));
			node.borrow_mut().children.push(child);
			node.borrow_mut().guard.replace(guard);
		};
		update_sender.send(Box::new(update)).ok();

		Ok(())
	}

	async fn expand_process(
		client: &tg::Client,
		counter: UpdateCounter,
		process: tg::Process,
		options: &Options,
		position: u64,
		update_sender: NodeUpdateSender,
	) -> tg::Result<()> {
		if !options.graph {
			Self::expand_children(client, &counter, &process, position, &update_sender).await?;
			return Ok(());
		}

		// Build the command and children group only on the first expansion.
		if position == 0 {
			let command = process.command_with_instance(client).await?;
			let value = match command {
				tg::Either::Left(command) if !options.inline => {
					tg::Value::Object(command_handle(command)?.into())
				},
				tg::Either::Left(command) => tg::Value::from(
					tangram_util::json::to_value(&command)
						.map_err(|error| tg::error!(!error, "failed to serialize the command"))?,
				),
				tg::Either::Right(command) => tg::Value::Object(command.into()),
			};
			let metadata = if options.expand_metadata {
				get_process_metadata_as_value(client, &process).await.ok()
			} else {
				None
			};
			let client = client.clone();
			let guard = counter.guard();
			let update = move |node: Rc<RefCell<Node>>| {
				let command = Self::create_node(
					&client,
					&node,
					Some("command".to_owned()),
					Some(tg::Named::with_node(Item::Value(value))),
				);
				node.borrow_mut().children.push(command);
				if let Some(metadata) = metadata {
					let metadata = Self::create_node(
						&client,
						&node,
						Some("metadata".to_owned()),
						Some(tg::Named::with_node(Item::Value(metadata))),
					);
					node.borrow_mut().children.push(metadata);
				}
				let group = Self::create_node(&client, &node, None, None);
				{
					let mut group = group.borrow_mut();
					group.depth = node.borrow().depth;
					group.expand(&client);
				}
				let mut node = node.borrow_mut();
				node.children.push(group);
				node.guard.replace(guard);
			};
			update_sender.send(Box::new(update)).ok();
		}

		// Keep the output wait inside the process expansion.
		let Ok(outcome) = process
			.wait_with_instance(client, tg::process::wait::Options::default())
			.await
		else {
			return Ok(());
		};
		if let Some(output) = outcome.output {
			let client = client.clone();
			let guard = counter.guard();
			let update = move |node: Rc<RefCell<Node>>| {
				let output = Self::create_node(
					&client,
					&node,
					Some("output".into()),
					Some(tg::Named::with_node(Item::Value(output))),
				);
				let mut node = node.borrow_mut();
				node.children.insert(0, output);
				node.guard.replace(guard);
			};
			update_sender.send(Box::new(update)).ok();
		}

		Ok(())
	}

	async fn expand_children(
		client: &tg::Client,
		counter: &UpdateCounter,
		process: &tg::Process,
		position: u64,
		update_sender: &NodeUpdateSender,
	) -> tg::Result<()> {
		let options = tg::process::children::get::Options {
			position: Some(std::io::SeekFrom::Start(position)),
			..Default::default()
		};
		let mut children = process.children_with_instance(client, options).await?;
		while let Some(child) = children.try_next().await? {
			let name = child.name().clone();
			let child = tg::Named::new(Item::Process(child), name);
			let client = client.clone();
			let guard = counter.guard();
			let update = move |node: Rc<RefCell<Node>>| {
				let child = Self::create_node(&client, &node, None, Some(child));
				let mut node = node.borrow_mut();
				if node.empty_group() {
					node.title = "children".into();
				}
				node.children.push(child);
				node.guard.replace(guard);
			};
			update_sender.send(Box::new(update)).ok();
		}

		Ok(())
	}

	async fn expand_symlink(
		client: &tg::Client,
		symlink: tg::Symlink,
		update_sender: NodeUpdateSender,
		guard: UpdateGuard,
	) -> tg::Result<()> {
		let object = symlink.object_with_instance(client).await?;
		let children = match object.as_ref() {
			tg::symlink::Object::Pointer(pointer) => [
				(
					"graph".to_owned(),
					tg::Value::Object(pointer.graph.clone().into()),
				),
				(
					"index".to_owned(),
					tg::Value::Number(pointer.index.to_f64().unwrap()),
				),
				(
					"kind".to_owned(),
					tg::Value::String(pointer.kind.to_string()),
				),
			]
			.into_iter()
			.collect(),
			tg::symlink::Object::Node(node) => {
				let mut children = Vec::new();
				if let Some(artifact) = &node.artifact {
					let artifact = match artifact {
						tg::graph::Edge::Index(_) => return Err(tg::error!("missing graph")),
						tg::graph::Edge::Pointer(pointer) => {
							pointer.get_with_instance(client).await?.into()
						},
						tg::graph::Edge::Object(artifact) => artifact.clone().into(),
					};
					children.push(("artifact".to_owned(), tg::Value::Object(artifact)));
				}
				if let Some(path) = &node.path {
					let path = path.to_string_lossy().to_string();
					children.push(("path".to_owned(), tg::Value::String(path)));
				}
				children
			},
		};
		let metadata = get_object_metadata_as_value(client, symlink.clone()).await?;
		symlink.unload();

		// Send the update.
		let client = client.clone();
		let update = move |node: Rc<RefCell<Node>>| {
			node.borrow_mut().guard.replace(guard);
			for (name, child) in children {
				let item = tg::Named::with_node(Item::Value(child));
				let child = Self::create_node(&client, &node, Some(name), Some(item));
				node.borrow_mut().children.push(child);
			}
			if node.borrow().options.expand_metadata {
				let metadata = Self::create_node(
					&client,
					&node,
					Some("metadata".to_owned()),
					Some(tg::Named::with_node(Item::Value(metadata))),
				);
				node.borrow_mut().children.push(metadata);
			}
		};
		update_sender.send(Box::new(update)).ok();

		Ok(())
	}

	async fn expand_task(
		client: &tg::Client,
		counter: UpdateCounter,
		selection: Selection,
		options: &Options,
		position: u64,
		after: Option<tg::Id>,
		update_sender: NodeUpdateSender,
	) {
		let result = match &selection {
			Selection::Children(process) => {
				Self::expand_children(client, &counter, process, position, &update_sender).await
			},
			Selection::Item(item) if options.ancestors => {
				Self::expand_ancestors(client, &counter, item, options, after, &update_sender).await
			},
			Selection::Item(Item::Id(_)) => Ok(()),
			Selection::Item(Item::Group(group)) => {
				Self::expand_parent(
					client,
					counter.clone(),
					group.location.clone().map(Into::into),
					&group.data.id.clone().into(),
					update_sender.clone(),
				)
				.await
			},
			Selection::Item(Item::Organization(organization)) => {
				Self::expand_parent(
					client,
					counter.clone(),
					organization.location.clone().map(Into::into),
					&organization.data.id.clone().into(),
					update_sender.clone(),
				)
				.await
			},
			Selection::Item(Item::Process(process)) => {
				Self::expand_process(
					client,
					counter.clone(),
					process.clone(),
					options,
					position,
					update_sender.clone(),
				)
				.await
			},
			Selection::Item(Item::Sandbox(sandbox)) => {
				Self::expand_sandbox(
					client,
					counter.clone(),
					sandbox,
					position,
					update_sender.clone(),
				)
				.await
			},
			Selection::Item(Item::Tag(tag)) => {
				Self::expand_tag(client, counter.clone(), tag, update_sender.clone()).await
			},
			Selection::Item(Item::User(user)) => {
				Self::expand_parent(
					client,
					counter.clone(),
					user.location.clone().map(Into::into),
					&user.data.id.clone().into(),
					update_sender.clone(),
				)
				.await
			},
			Selection::Item(Item::Value(value)) => {
				Self::expand_value(
					client,
					counter.clone(),
					value.clone(),
					update_sender.clone(),
				)
				.await
			},
		};
		if let Err(error) = result {
			let guard = counter.guard();
			let update = move |node: Rc<RefCell<Node>>| {
				node.borrow_mut().indicator.replace(Indicator::Error);
				if !node.borrow().is_process() {
					node.borrow_mut().title = error.to_string();
				}
				node.borrow_mut().guard.replace(guard);
			};
			update_sender.send(Box::new(update)).ok();
		} else if !options.inline {
			// Mark leaves after applying all updates from the expansion.
			update_sender
				.send(Box::new(|node| {
					let mut node = node.borrow_mut();
					node.expansion_finished = true;
					node.expansion = None;
					if node.children.is_empty() && node.expanded == Some(true) {
						node.expanded = None;
					}
				}))
				.ok();
		}
	}

	async fn expand_template(
		client: &tg::Client,
		template: tg::Template,
		update_sender: NodeUpdateSender,
		guard: UpdateGuard,
	) -> tg::Result<()> {
		let array = template
			.components
			.into_iter()
			.map(|component| {
				let mut map = BTreeMap::new();
				match component {
					tg::template::Component::Artifact(artifact) => {
						map.insert("kind".to_owned(), tg::Value::String("artifact".to_owned()));
						map.insert("value".to_owned(), tg::Value::Object(artifact.into()));
					},
					tg::template::Component::String(string) => {
						map.insert("kind".to_owned(), tg::Value::String("string".to_owned()));
						map.insert("value".to_owned(), tg::Value::String(string));
					},
					tg::template::Component::Placeholder(placeholder) => {
						map.insert(
							"kind".to_owned(),
							tg::Value::String("placeholder".to_owned()),
						);
						map.insert("value".to_owned(), tg::Value::Placeholder(placeholder));
					},
					tg::template::Component::Secret(secret) => {
						map.insert("kind".to_owned(), tg::Value::String("secret".to_owned()));
						map.insert("value".to_owned(), tg::Value::Secret(secret));
					},
				}
				tg::Value::Map(map)
			})
			.collect();
		let value = tg::Value::Array(array);
		let client = client.clone();
		let update = move |node: Rc<RefCell<Node>>| {
			node.borrow_mut().guard.replace(guard);
			let item = tg::Named::with_node(Item::Value(value));
			let child =
				Self::create_node(&client, &node, Some("components".to_owned()), Some(item));
			node.borrow_mut().children.push(child);
		};
		update_sender.send(Box::new(update)).ok();
		Ok(())
	}

	async fn expand_value(
		client: &tg::Client,
		counter: UpdateCounter,
		value: tg::Value,
		update_sender: NodeUpdateSender,
	) -> tg::Result<()> {
		let guard = counter.guard();
		match value {
			tg::Value::Array(array) => {
				Self::expand_array(client, array, update_sender, guard).await?;
			},
			tg::Value::Map(map) => {
				Self::expand_map(client, map, update_sender, guard).await?;
			},
			tg::Value::Object(object) => {
				Self::expand_object(client, object, update_sender, guard).await?;
			},
			tg::Value::Mutation(mutation) => {
				Self::expand_mutation(client, mutation, update_sender, guard).await?;
			},
			tg::Value::Template(template) => {
				Self::expand_template(client, template, update_sender, guard).await?;
			},
			_ => (),
		}
		Ok(())
	}

	pub fn handle(&mut self, event: &ct::event::Event) {
		if let ct::event::Event::Key(event) = event {
			self.pending.clear();
			match (event.code, event.modifiers) {
				(ct::event::KeyCode::Char('G'), ct::event::KeyModifiers::SHIFT) => {
					self.bottom();
				},
				(ct::event::KeyCode::Char('g'), ct::event::KeyModifiers::NONE) => {
					self.top();
				},
				(
					ct::event::KeyCode::Char('h') | ct::event::KeyCode::Left,
					ct::event::KeyModifiers::NONE,
				) => {
					self.collapse();
				},
				(
					ct::event::KeyCode::Char('j') | ct::event::KeyCode::Down,
					ct::event::KeyModifiers::NONE,
				) => {
					self.down();
				},
				(
					ct::event::KeyCode::Char('k') | ct::event::KeyCode::Up,
					ct::event::KeyModifiers::NONE,
				) => {
					self.up();
				},
				(
					ct::event::KeyCode::Char('l') | ct::event::KeyCode::Right,
					ct::event::KeyModifiers::NONE,
				) => {
					self.expand();
				},
				(ct::event::KeyCode::Char('y'), ct::event::KeyModifiers::NONE) => {
					self.yank();
				},
				(ct::event::KeyCode::Enter, ct::event::KeyModifiers::NONE) => {
					self.push();
				},
				(
					ct::event::KeyCode::Backspace | ct::event::KeyCode::Delete,
					ct::event::KeyModifiers::NONE,
				) => {
					self.pop();
				},
				_ => (),
			}
		}
		if let ct::event::Event::Mouse(event) = event
			&& self
				.rect
				.is_some_and(|rect| rect.contains(Position::new(event.column, event.row)))
		{
			match &event.kind {
				MouseEventKind::Down(ct::event::MouseButton::Left) => {
					let rect = self.rect.unwrap();
					let index = self.scroll.0 + usize::from(event.row - rect.y);
					let Some(node) = self.nodes().get(index).cloned() else {
						return;
					};
					self.pending.clear();
					self.select(node.clone());
					let root = &self.roots.last().unwrap().node;
					let depth = Self::ancestors(&node)
						.iter()
						.take_while(|n| !Rc::ptr_eq(n, root))
						.count();
					let column = self.scroll.1 + usize::from(event.column - rect.x);
					if column == 2 * depth {
						let expanded = node.borrow().expanded;
						match expanded {
							Some(false) => self.expand(),
							Some(true) => self.collapse(),
							None => (),
						}
					}
				},
				MouseEventKind::ScrollDown => {
					if event.modifiers.contains(KeyModifiers::SHIFT) {
						self.scroll_right();
					} else {
						self.scroll_down();
					}
				},
				MouseEventKind::ScrollUp => {
					if event.modifiers.contains(KeyModifiers::SHIFT) {
						self.scroll_left();
					} else {
						self.scroll_up();
					}
				},
				MouseEventKind::ScrollLeft => self.scroll_left(),
				MouseEventKind::ScrollRight => self.scroll_right(),
				_ => (),
			}
		}
	}

	fn is_last_child(&self, node: &Rc<RefCell<Node>>) -> bool {
		let Some(parent) = node
			.borrow()
			.parent
			.clone()
			.and_then(|parent| parent.upgrade())
		else {
			return true;
		};
		parent
			.borrow()
			.children
			.iter()
			.rev()
			.find(|child| !child.borrow().hidden(self.collapse_process_children))
			.is_none_or(|child| Rc::ptr_eq(child, node))
	}

	fn item_label(item: &tg::Named<Item>) -> Option<String> {
		if matches!(item.node, Item::Process(_)) {
			return None;
		}
		if let Some(tag) = &item.name.tag {
			return Some(tag.to_string());
		}
		if let Some(id) = &item.name.id {
			return Some(id.to_string());
		}
		if let Some(path) = &item.name.path {
			return Some(path.display().to_string());
		}
		None
	}

	fn display_title(item: &tg::Named<Item>, options: &Options) -> String {
		if !options.inline
			&& let Item::Value(value) = &item.node
		{
			match value {
				tg::Value::Object(tg::Object::Command(command)) => return command.id().to_string(),
				tg::Value::Array(_)
				| tg::Value::Bytes(_)
				| tg::Value::Map(_)
				| tg::Value::Object(_) => (),
				_ => return data::compact_value(value),
			}
		}
		Self::item_title(item)
	}

	fn item_title(item: &tg::Named<Item>) -> String {
		match &item.node {
			Item::Group(group) => group.data.specifier.to_string(),
			Item::Id(id) => id.to_string(),
			Item::Organization(organization) => organization.data.specifier.to_string(),
			Item::Process(process) => item
				.name
				.custom
				.as_deref()
				.map_or_else(|| process.id().to_string(), str::to_owned),
			Item::Sandbox(sandbox) => sandbox.id().to_string(),
			Item::Tag(tag) => tag.specifier.to_string(),
			Item::User(user) => user.data.specifier.to_string(),
			Item::Value(value) => match value {
				tg::Value::Null => "null".to_owned(),
				tg::Value::Bool(bool) => {
					if *bool {
						"true".to_owned()
					} else {
						"false".to_owned()
					}
				},
				tg::Value::Number(number) => number.to_string(),
				tg::Value::String(string) => format!("\"{string}\""),
				tg::Value::Array(_) => "array".to_owned(),
				tg::Value::Map(_) => "map".to_owned(),
				tg::Value::Module(module) => module.to_string(),
				tg::Value::Object(object) => Self::object_id(object),
				tg::Value::Bytes(_) => "bytes".to_owned(),
				tg::Value::Mutation(_) => "mutation".to_owned(),
				tg::Value::Template(_) => "template".to_owned(),
				tg::Value::Placeholder(placeholder) => {
					format!("placeholder(\"{}\")", placeholder.name)
				},
				tg::Value::Secret(secret) => secret.to_string(),
			},
		}
	}

	pub fn new(client: &tg::Client, item: tg::Named<Item>, options: Options) -> Self {
		let mut options = options;
		options.graph |= !matches!(item.node, Item::Process(_));
		let collapse_process_children = options.collapse_process_children;
		let root = Self::root(item, options);
		let counter = root.borrow().counter.clone();
		let roots = vec![Root {
			alternate: None,
			node: root.clone(),
			opposite: None,
			original: root.clone(),
			scroll: (0, 0),
		}];
		Self {
			client: client.clone(),
			collapse_process_children,
			counter,
			num_rendered_columns: 0,
			pending: Vec::new(),
			rect: None,
			roots,
			scroll: (0, 0),
			search: None,
			selected: root,
			selection_changed: false,
			visible: false,
		}
	}

	fn root(item: tg::Named<Item>, options: Options) -> Rc<RefCell<Node>> {
		let counter = UpdateCounter::new();
		let expanded_nodes = Rc::new(RefCell::new(HashSet::new()));
		let options = Rc::new(options);

		let label = Self::item_label(&item).filter(|label| !label.is_empty());
		let title = Self::display_title(&item, &options);
		let expand = options.depth.is_none_or(|max_depth| max_depth > 0)
			&& if options.ancestors {
				Self::item_id(&item.node)
					.is_some_and(|id| expanded_nodes.borrow_mut().insert(NodeID(id)))
			} else {
				Self::should_expand(&item.node, &options, &expanded_nodes)
					|| (!options.inline && matches!(item.node, Item::Process(_)))
			};

		Rc::new(RefCell::new(Node {
			auto_expanded: expand,
			children: Vec::new(),
			counter,
			depth: 0,
			details: None,
			details_needed: false,
			expanded: Self::expandable(&item.node, &options).then_some(expand),
			expanded_nodes,
			expansion: None,
			expansion_finished: false,
			finished_at: None,
			guard: None,
			has_log: false,
			indicator: None,
			item: Some(item),
			label,
			options,
			parent: None,
			started_at: None,
			status: None,
			subscription: None,
			title,
		}))
	}

	pub(super) fn set_visibility(&mut self, visible: bool, follow_selected: bool) {
		if self.visible != visible {
			self.visible = visible;
			if visible {
				self.resume();
				self.follow_selection();
			} else {
				self.suspend(None, follow_selected);
			}
		}
		if !visible {
			let mut selected = self.selected.borrow_mut();
			if follow_selected {
				selected.subscribe(&self.client);
			} else {
				selected.subscription = None;
			}
		}
	}

	fn resume(&self) {
		let mut stack = vec![self.roots.last().unwrap().node.clone()];
		while let Some(node) = stack.pop() {
			let mut node = node.borrow_mut();
			node.resume(&self.client);
			stack.extend(node.children.iter().cloned());
		}
	}

	fn suspend(&self, keep: Option<&Rc<RefCell<Node>>>, follow_selected: bool) {
		// Keep the navigation state and discard the requests and their pending updates.
		let mut stack = vec![self.roots.last().unwrap().node.clone()];
		while let Some(node) = stack.pop() {
			if keep.is_some_and(|keep| Rc::ptr_eq(keep, &node)) {
				continue;
			}
			let follow = follow_selected && Rc::ptr_eq(&node, &self.selected);
			let mut node = node.borrow_mut();
			if !follow {
				node.subscription = None;
			}
			node.details = None;
			node.expansion = None;
			node.guard = None;
			stack.extend(node.children.iter().cloned());
		}
	}

	pub fn ensure_root_selected(&mut self) {
		let root = self.roots.last().unwrap().node.clone();
		self.select(root);
	}

	fn nodes(&self) -> Vec<Rc<RefCell<Node>>> {
		let mut nodes = Vec::new();
		let mut stack = vec![self.roots.last().unwrap().node.clone()];
		while let Some(node) = stack.pop() {
			let depth = node.borrow().depth;
			let max_depth = node.borrow().options.depth;
			if max_depth.is_some_and(|max_depth| depth > max_depth) {
				continue;
			}
			nodes.push(node.clone());
			let descend = !matches!(node.borrow().expanded, Some(false))
				&& max_depth.is_none_or(|max_depth| depth < max_depth);
			if descend {
				stack.extend(
					node.borrow()
						.children
						.iter()
						.rev()
						.filter(|child| !child.borrow().hidden(self.collapse_process_children))
						.cloned(),
				);
			}
		}
		nodes
	}

	fn object_id(object: &tg::Object) -> String {
		object
			.state()
			.try_get_id()
			.map_or_else(|| "object".to_owned(), |id| id.to_string())
	}

	pub fn process_selected(&self) -> bool {
		self.selected.borrow().is_process()
	}

	pub(super) fn selected_status(&self) -> Option<tg::process::Status> {
		self.selected.borrow().status
	}

	pub fn selected_process_finished(&self) -> bool {
		self.selected_status() == Some(tg::process::Status::Finished)
	}

	pub fn process_root(&self) -> bool {
		self.roots.last().unwrap().node.borrow().is_process()
	}

	pub fn selected_title(&self, width: usize) -> String {
		let node = self.selected.borrow();
		node.label
			.as_ref()
			.map_or_else(|| node.compact_title(width), |label| shorten(label, width))
	}

	pub fn title(&self, width: usize) -> String {
		let root = self.roots.last().unwrap();
		let title = if self.ancestor_mode() {
			"Tree (ancestor mode)"
		} else if root.node.borrow().options.graph {
			"Tree (graph)"
		} else if self.collapse_process_children {
			"Tree (successes hidden)"
		} else {
			"Tree (processes)"
		};
		if self.roots.len() == 1 || width <= title.width() + 1 {
			return shorten(title, width);
		}
		let names = self
			.roots
			.iter()
			.map(|root| {
				let node = root.node.borrow();
				node.label
					.as_ref()
					.map_or_else(|| node.compact_title(18), |label| shorten(label, 18))
			})
			.collect::<Vec<_>>();
		let path = breadcrumb(&names, width - title.width() - 1);
		format!("{title} {path}")
	}

	pub(super) fn process_tree(&self) -> bool {
		!self.ancestor_mode() && !self.roots.last().unwrap().node.borrow().options.graph
	}

	pub(super) fn successes_hint(&self) -> &'static str {
		if self.collapse_process_children {
			"show succeeded"
		} else {
			"hide succeeded"
		}
	}

	pub(super) fn toggle_successes(&mut self) {
		self.collapse_process_children = !self.collapse_process_children;
		self.reconcile_selection();
		if let Some(index) = self
			.nodes()
			.iter()
			.position(|node| Rc::ptr_eq(node, &self.selected))
		{
			self.clamp_scroll(index);
		}
	}

	pub(super) fn ancestor_mode(&self) -> bool {
		self.roots.last().unwrap().node.borrow().options.ancestors
	}

	pub(super) fn toggle_direction(&mut self) {
		// Only indexed items have parents.
		let current = self.roots.last().unwrap().node.clone();
		let Some(item) = current.borrow().item.clone() else {
			return;
		};
		if Self::item_id(&item.node).is_none() {
			return;
		}

		// Keep each direction's expansion state and cancel its pending work while hidden.
		self.search = None;
		self.pending.clear();
		self.suspend(None, false);
		let root = self.roots.last_mut().unwrap();
		root.node = root.opposite.take().unwrap_or_else(|| {
			let node = current.borrow();
			let mut options = (*node.options).clone();
			options.ancestors = !options.ancestors;
			options.depth = options.depth.map(|max| max.saturating_sub(node.depth));
			Self::root(item, options)
		});
		root.opposite = Some(current);
		self.counter = root.node.borrow().counter.clone();
		self.scroll = (0, 0);
		self.ensure_root_selected();
		if self.visible {
			self.resume();
		}
	}

	pub fn toggle(&mut self) {
		if !self.process_root() {
			if !self.process_selected() {
				return;
			}
			self.push();
		}
		self.search = None;
		self.suspend(None, false);
		let root = self.roots.last_mut().unwrap();
		let (alternate, scroll) = root.alternate.take().unwrap_or_else(|| {
			let node = root.node.borrow();
			let mut options = (*node.options).clone();
			options.graph = !options.graph;
			options.depth = options.depth.map(|max| max.saturating_sub(node.depth));
			(Self::root(node.item.clone().unwrap(), options), (0, 0))
		});

		// Follow the same process path as the new view receives its children.
		self.pending = Self::ancestors(&self.selected)
			.iter()
			.take_while(|node| !Rc::ptr_eq(node, &root.node))
			.filter_map(|node| node.borrow().process_id())
			.collect();
		let previous = std::mem::replace(&mut root.node, alternate);
		root.alternate = Some((previous, self.scroll));
		self.scroll = scroll;
		self.counter = root.node.borrow().counter.clone();
		self.ensure_root_selected();
		if self.visible {
			self.resume();
			self.follow_selection();
		}
	}

	fn follow_selection(&mut self) {
		while let Some(id) = self.pending.last().cloned() {
			self.expand();
			let group = self
				.selected
				.borrow()
				.children
				.iter()
				.find(|child| child.borrow().item.is_none())
				.cloned();
			let parent = group.unwrap_or_else(|| self.selected.clone());
			if parent.borrow().expanded == Some(false) {
				parent.borrow_mut().expand(&self.client);
			}
			let child = parent
				.borrow()
				.children
				.iter()
				.find(|child| child.borrow().process_id().as_ref() == Some(&id))
				.cloned();
			let Some(child) = child else { return };
			if child.borrow().hidden(self.collapse_process_children) {
				self.pending.clear();
				return;
			}
			self.pending.pop();
			self.select(child);
			if self.pending.is_empty()
				&& let Some(index) = self
					.nodes()
					.iter()
					.position(|node| Rc::ptr_eq(node, &self.selected))
			{
				self.clamp_scroll(index);
			}
		}
	}

	pub(super) fn find(&mut self, find: Find) -> bool {
		self.pending.clear();
		let nodes = self.nodes();
		let start = nodes
			.iter()
			.position(|node| Rc::ptr_eq(node, &self.selected))
			.unwrap_or_default();
		let hits = nodes
			.iter()
			.enumerate()
			.filter_map(|(index, node)| {
				let node = node.borrow();
				let matches = match find {
					Find::Failure { .. } => matches!(node.indicator, Some(Indicator::Failed)),
					Find::Search { .. } => node.matches(self.search.as_ref()?),
					Find::Unfinished { .. } => matches!(
						node.status,
						Some(tg::process::Status::Queued | tg::process::Status::Started)
					),
				};
				matches.then_some(index)
			})
			.collect::<Vec<_>>();
		let current = if hits.is_empty() {
			0
		} else if matches!(
			find,
			Find::Failure { backwards: true }
				| Find::Search { backwards: true }
				| Find::Unfinished { backwards: true }
		) {
			(hits.partition_point(|index| *index < start) + hits.len() - 1) % hits.len()
		} else {
			hits.partition_point(|index| *index <= start) % hits.len()
		};
		if matches!(find, Find::Search { .. })
			&& let Some(search) = &mut self.search
		{
			search.current = current;
			search.total = hits.len();
		}
		let Some(&index) = hits.get(current) else {
			return false;
		};
		self.select(nodes[index].clone());
		self.clamp_scroll(index);
		true
	}

	fn pop(&mut self) {
		if self.roots.len() > 1 {
			self.search = None;
			let previous = self.roots.pop().unwrap();
			self.scroll = previous.scroll;
			self.counter = self.roots.last().unwrap().node.borrow().counter.clone();
			if !self.selection_visible() {
				self.select(previous.original);
			}
			if self.visible {
				self.resume();
			}
			self.reconcile_selection();
		}
	}

	async fn process_update_task(
		client: &tg::Client,
		counter: UpdateCounter,
		process: &tg::Process,
		update_sender: NodeUpdateSender,
	) -> tg::Result<()> {
		let mut stream = process
			.status_with_instance(client, tg::process::status::Options::default())
			.await?;
		while let Some(status) = stream.try_next().await? {
			let guard = counter.guard();
			let update = move |node: Rc<RefCell<Node>>| {
				let mut node = node.borrow_mut();
				node.set_status(status);
				node.guard.replace(guard);
			};
			update_sender.send(Box::new(update)).ok();
		}
		Ok(())
	}

	fn push(&mut self) {
		if !Rc::ptr_eq(self.roots.last().map(|r| &r.node).unwrap(), &self.selected) {
			self.search = None;
			self.suspend(Some(&self.selected), false);
			self.roots.push(Root {
				alternate: None,
				node: self.selected.clone(),
				opposite: None,
				original: self.selected.clone(),
				scroll: self.scroll,
			});
			self.scroll = (0, 0);
		}
	}

	pub fn render(&mut self, rect: Rect, buffer: &mut Buffer) {
		// Get the current time.
		let now = std::time::SystemTime::now()
			.duration_since(std::time::UNIX_EPOCH)
			.unwrap()
			.as_millis();

		// Get the expanded nodes.
		let nodes = self.nodes();

		// Count matches as the expanded tree changes.
		if let Some(search) = &mut self.search {
			search.total = 0;
			for node in &nodes {
				if node.borrow().matches(search) {
					if Rc::ptr_eq(node, &self.selected) {
						search.current = search.total;
					}
					search.total += 1;
				}
			}
			search.current = search.current.min(search.total.saturating_sub(1));
		}

		// Mark all visible nodes as displayed, including those outside the viewport.
		for node in &nodes {
			node.borrow_mut().guard.take();
		}

		// Clamp the scroll and filter by the viewport.
		let height = rect.height.to_usize().unwrap();
		if self.rect.is_some_and(|old| old.height != rect.height)
			&& let Some(index) = nodes
				.iter()
				.position(|node| Rc::ptr_eq(node, &self.selected))
		{
			self.rect = Some(rect);
			self.clamp_scroll(index);
		}
		self.scroll.0 = self.scroll.0.min(nodes.len().saturating_sub(height));
		let nodes = nodes.into_iter().skip(self.scroll.0).take(height);

		// Render the nodes.
		let mut num_rendered_columns = 0;
		let mut lines = Vec::new();
		let mut selected_row = None;
		for (row, node) in rect.rows().zip(nodes) {
			let mut line = tui::text::Line::default();
			let selected = Rc::ptr_eq(&node, &self.selected);

			let mut prefix = String::new();
			for ancestor in Self::ancestors(&node)
				.iter()
				.skip(1)
				.rev()
				.skip_while(|ancestor| !Rc::ptr_eq(ancestor, &self.roots.last().unwrap().node))
				.skip(1)
			{
				let is_last_child = self.is_last_child(ancestor);
				let string = if is_last_child { "  " } else { "│ " };
				prefix.push_str(string);
			}
			if !Rc::ptr_eq(&node, &self.roots.last().unwrap().node) {
				let is_last_child = self.is_last_child(&node);
				let string = if is_last_child { "└─" } else { "├─" };
				prefix.push_str(string);
			}
			line.push_span(prefix.dim());
			let node = node.borrow();
			let disclosure = match node.expanded {
				Some(true) => "▾ ",
				Some(false) => "▸ ",
				None => "· ",
			};
			line.push_span(disclosure.dim());
			if node.options.ancestors || node.options.graph {
				line.push_span(node.icon());
				line.push_span(" ");
			}
			if selected {
				selected_row = Some(row);
				line = line.white();
				for span in &mut line.spans {
					span.style.fg = None;
				}
			}
			line.spans.extend(node.line(now, selected, false).spans);
			let duration = node.duration();
			let duration_width = duration.as_ref().map_or(0, |duration| duration.width() + 1);
			let available = usize::from(rect.width).saturating_sub(duration_width);
			if duration.is_some()
				&& available > 10
				&& self.scroll.1 == 0
				&& line.width() > available
				&& let Some(title) = line.spans.pop()
			{
				let width = available.saturating_sub(line.width() + 1);
				line.push_span(Span::styled(node.compact_title(width), title.style));
			}
			if let Some(duration) = duration
				&& line.width() + duration.width() + 1 < usize::from(rect.width)
			{
				line.push_span(format!(" {duration}").dim());
			}
			num_rendered_columns = num_rendered_columns.max(line.width());
			lines.push(line);
		}
		self.num_rendered_columns = num_rendered_columns;
		let max = self
			.num_rendered_columns
			.saturating_sub(rect.width.to_usize().unwrap());
		self.scroll.1 = self.scroll.1.min(max);
		tui::widgets::Paragraph::new(lines)
			.scroll((0, self.scroll.1.to_u16().unwrap_or(u16::MAX)))
			.render(rect, buffer);

		if let Some(row) = selected_row {
			let style = Style::default().on_blue();
			buffer.set_style(row, style);
		}
		if let Some(search) = &self.search {
			search.highlight(rect, buffer, selected_row.map(|row| row.y));
		}
		self.rect.replace(rect);
	}

	fn select(&mut self, node: Rc<RefCell<Node>>) {
		if Rc::ptr_eq(&self.selected, &node) {
			return;
		}
		if !self.visible {
			self.selected.borrow_mut().subscription = None;
		}
		self.selected = node;
		self.selection_changed = true;
	}

	pub(super) fn take_selection_changed(&mut self) -> bool {
		std::mem::take(&mut self.selection_changed)
	}

	pub(super) fn selection(&self) -> Selection {
		self.selected.borrow().selection()
	}

	pub(super) fn selected_process(&self) -> Option<tg::Process> {
		self.selected.borrow().process().cloned()
	}

	fn bottom(&mut self) {
		let nodes = self.nodes();
		self.select(nodes.last().unwrap().clone());
		let height = self.rect.map_or(0, |rect| rect.height.to_usize().unwrap());
		self.scroll.0 = nodes.len().saturating_sub(height);
	}

	fn top(&mut self) {
		let nodes = self.nodes();
		self.select(nodes.first().unwrap().clone());
		self.scroll.0 = 0;
	}

	fn up(&mut self) {
		let nodes = self.nodes();
		let index = nodes
			.iter()
			.position(|node| Rc::ptr_eq(node, &self.selected))
			.unwrap();
		let index = index.saturating_sub(1);
		self.select(nodes[index].clone());
		self.clamp_scroll(index);
	}

	pub fn update(&mut self) -> bool {
		// Visit children added by each update before rendering the next frame.
		let mut changed = false;
		let root = if self.visible {
			&self.roots.last().unwrap().node
		} else {
			&self.selected
		};
		let mut stack = vec![root.clone()];
		while let Some(node) = stack.pop() {
			loop {
				let update = {
					let node = node.borrow();
					node.subscription
						.as_ref()
						.and_then(|status| status.receiver.try_recv().ok())
						.or_else(|| node.details.as_ref()?.receiver.try_recv().ok())
						.or_else(|| node.expansion.as_ref()?.receiver.try_recv().ok())
				};
				let Some(update) = update else {
					break;
				};
				update(node.clone());
				changed = true;
			}
			if !node.borrow().options.inline {
				node.borrow_mut().guard.take();
			}
			if self.visible {
				node.borrow_mut().load_details(&self.client);
				stack.extend(node.borrow().children.iter().rev().cloned());
			}
		}
		if self.visible && changed {
			self.reconcile_selection();
			self.follow_selection();
		}

		changed
	}

	fn reconcile_selection(&mut self) {
		if self.selection_visible() {
			return;
		}
		let nodes = self.nodes();
		let selected = Self::ancestors(&self.selected)
			.into_iter()
			.skip(1)
			.find(|ancestor| nodes.iter().any(|node| Rc::ptr_eq(node, ancestor)))
			.unwrap_or_else(|| self.roots.last().unwrap().node.clone());
		let index = nodes
			.iter()
			.position(|node| Rc::ptr_eq(node, &selected))
			.unwrap_or_default();
		self.select(selected);
		self.clamp_scroll(index);
	}

	fn selection_visible(&self) -> bool {
		let root = &self.roots.last().unwrap().node;
		let mut node = self.selected.clone();
		loop {
			let depth = node.borrow().depth;
			let max_depth = node.borrow().options.depth;
			if max_depth.is_some_and(|max_depth| depth > max_depth) {
				return false;
			}
			if Rc::ptr_eq(&node, root) {
				return true;
			}
			let Some(parent) = node.borrow().parent.as_ref().and_then(Weak::upgrade) else {
				return false;
			};
			if node.borrow().hidden(self.collapse_process_children)
				|| matches!(parent.borrow().expanded, Some(false))
				|| !parent
					.borrow()
					.children
					.iter()
					.any(|child| Rc::ptr_eq(child, &node))
			{
				return false;
			}
			node = parent;
		}
	}

	pub fn clear_guards(&mut self) {
		let mut stack = vec![self.roots.last().unwrap().node.clone()];
		while let Some(node) = stack.pop() {
			node.borrow_mut().guard.take();
			stack.extend(node.borrow().children.iter().rev().cloned());
		}
	}

	fn yank(&self) {
		let Some(item) = self.selected.borrow().item.clone() else {
			return;
		};
		let contents = match &item.node {
			Item::Group(group) => group.data.specifier.to_string(),
			Item::Id(id) => id.to_string(),
			Item::Organization(organization) => organization.data.specifier.to_string(),
			Item::Process(process) => item
				.name
				.custom
				.as_deref()
				.map_or_else(|| process.id().to_string(), str::to_owned),
			Item::Sandbox(sandbox) => sandbox.id().to_string(),
			Item::Tag(tag) => tag.specifier.to_string(),
			Item::User(user) => user.data.specifier.to_string(),
			Item::Value(value) => {
				if let tg::Value::Object(object) = value {
					Self::object_id(object)
				} else {
					let options = tg::value::print::Options {
						blobs: false,
						color: false,
						depth: Some(0),
						indent: 0,
						indentation: None,
					};
					value.print(options)
				}
			},
		};
		super::yank(&contents);
	}
}

impl Drop for UpdateGuard {
	fn drop(&mut self) {
		self.num_pending.fetch_sub(1, Ordering::AcqRel);
		self.watch.send(()).ok();
	}
}

impl Drop for Node {
	fn drop(&mut self) {
		// Allow a recreated descendant to expand again after its parent was collapsed.
		if self.auto_expanded
			&& let Some(id) = self
				.item
				.as_ref()
				.and_then(|item| Tree::item_id(&item.node))
		{
			self.expanded_nodes.borrow_mut().remove(&NodeID(id));
		}
	}
}

impl Display {
	fn rows(&self, columns: usize, rows: usize) -> Vec<Row> {
		if columns == 0 || rows == 0 {
			return Vec::new();
		}
		let mut lines = Vec::new();
		self.flatten(&mut lines, String::new(), "", columns);
		if lines.len() <= rows {
			return lines;
		}

		// Keep the highest priority rows in tree order, reserving the last row for the overflow count.
		let mut indices = (0..lines.len()).collect::<Vec<_>>();
		indices.sort_by_key(|index| std::cmp::Reverse(lines[*index].priority));
		indices.truncate(rows.saturating_sub(1).max(1));
		indices.sort_unstable();
		let omitted = lines.len() - indices.len();
		let mut indices = indices.into_iter().peekable();
		let mut lines = lines
			.into_iter()
			.enumerate()
			.filter_map(|(index, row)| indices.next_if_eq(&index).map(|_| row))
			.collect::<Vec<_>>();
		if rows > 1 {
			let line = Line::from(format!("… {omitted} more lines").dim());
			let row = Row {
				line,
				log: None,
				priority: 0,
			};
			lines.push(row);
		}

		lines
	}

	fn flatten(&self, lines: &mut Vec<Row>, prefix: String, branch: &str, columns: usize) {
		let mut line = Line::from(format!("{prefix}{branch}").dim());
		line.spans.extend(self.title.spans.clone());
		let row = Row {
			line,
			log: None,
			priority: self.priority,
		};
		lines.push(row);
		let prefix = match branch {
			"├╴" => format!("{prefix}│ "),
			"└╴" => format!("{prefix}  "),
			_ => prefix,
		};

		// Reserve a row for a log only when the terminal can show its text.
		if let Some(log) = &self.log
			&& prefix.width() + 2 < columns
		{
			let guide = if self.children.is_empty() {
				"  "
			} else {
				"│ "
			};
			let line = Line::from(format!("{prefix}{guide}").dim());
			let row = Row {
				line,
				log: Some(log.clone()),
				priority: 0,
			};
			lines.push(row);
		}
		for (index, child) in self.children.iter().enumerate() {
			let branch = if index + 1 == self.children.len() {
				"└╴"
			} else {
				"├╴"
			};
			child.flatten(lines, prefix.clone(), branch, columns);
		}
	}
}

fn write_line(output: &mut String, line: &Line<'_>, mut width: usize) {
	for span in &line.spans {
		if span.content.is_empty() {
			continue;
		}
		let text = tangram_cli_core::progress::clip(&span.content, width);
		if text.is_empty() {
			break;
		}
		let style = span.style;
		if style.add_modifier.contains(Modifier::DIM) {
			output.push_str("\x1b[2m");
		}
		if style.add_modifier.contains(Modifier::BOLD) {
			output.push_str("\x1b[1m");
		}
		output.push_str(match style.fg {
			Some(Color::Blue) => "\x1b[34m",
			Some(Color::Cyan) => "\x1b[36m",
			Some(Color::Green) => "\x1b[32m",
			Some(Color::Magenta) => "\x1b[35m",
			Some(Color::Red) => "\x1b[31m",
			Some(Color::Yellow) => "\x1b[33m",
			_ => "",
		});
		output.push_str(text);
		if style != Style::default() {
			output.push_str("\x1b[0m");
		}
		if text.len() != span.content.len() {
			break;
		}
		width = width.saturating_sub(text.width());
	}
}

fn seconds() -> i64 {
	std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap_or_default()
		.as_secs()
		.to_i64()
		.unwrap_or_default()
}

fn format_duration(start: i64, end: i64) -> String {
	let elapsed = end.saturating_sub(start).max(0);
	match elapsed {
		0 => "<1s".into(),
		1..60 => format!("{elapsed}s"),
		_ => format!("{}m {:02}s", elapsed / 60, elapsed % 60),
	}
}

fn shorten(text: &str, width: usize) -> String {
	let text = text.replace(char::is_control, " ");
	if width == 0 {
		return String::new();
	}
	if text.width() <= width {
		return text;
	}
	if let Some(suffix) = text.strip_prefix("pcs_…")
		&& suffix.is_ascii()
	{
		let prefix = if width >= 8 { "pcs_…" } else { "…" };
		let keep = width - prefix.width();
		return format!("{prefix}{}", &suffix[suffix.len().saturating_sub(keep)..]);
	}
	format!("{}…", tangram_cli_core::progress::clip(&text, width - 1))
}

fn breadcrumb(names: &[String], width: usize) -> String {
	let path = names.join(" › ");
	if path.width() <= width {
		return path;
	}

	// Keep the first root and as many of the most recent roots as fit.
	let current = names.last().unwrap();
	let first = &names[0];
	if names.len() > 2 && first.width() + 9 + current.width() <= width {
		let mut suffix = current.clone();
		for name in names[2..names.len() - 1].iter().rev() {
			if first.width() + 12 + suffix.width() + name.width() > width {
				break;
			}
			suffix = format!("{name} › {suffix}");
		}
		return format!("{first} › ... › {suffix}");
	}
	let separator = if names.len() > 2 {
		" › ... › "
	} else {
		" › "
	};
	let available = width.saturating_sub(separator.width());
	if available >= 8 {
		let left = first
			.width()
			.min((available / 2).max(available.saturating_sub(current.width())));
		return format!(
			"{}{separator}{}",
			shorten(first, left),
			shorten(current, available - left)
		);
	}
	if width <= 6 {
		return shorten(current, width);
	}
	format!("... › {}", shorten(current, width - 6))
}

fn command_handle(command: tg::command::Data) -> tg::Result<tg::Command> {
	let object = tg::command::Object::try_from_data(command)?;
	Ok(tg::Command::with_object(object))
}

fn command_fields(object: &tg::command::Object, inline: bool) -> Vec<(String, tg::Value)> {
	let argument = |arg: &tg::command::Value| {
		if !inline {
			return arg.clone().into_value();
		}
		let (kind, value) = match arg {
			tg::command::Value::String(value) => ("string", value),
			tg::command::Value::Value(value) => ("value", value),
		};
		tg::Value::Map(BTreeMap::from([
			("kind".into(), kind.into()),
			("value".into(), value.clone()),
		]))
	};
	let args = object.args.iter().map(argument).collect();
	let env = object
		.env
		.iter()
		.map(|(name, value)| (name.clone(), argument(value)))
		.collect();
	let mut executable = BTreeMap::new();
	if let Some(artifact) = &object.executable.artifact {
		executable.insert(
			"artifact".into(),
			tg::Value::Object(artifact.clone().into()),
		);
	}
	if let Some(path) = &object.executable.path {
		executable.insert("path".into(), tg::Value::String(path.display().to_string()));
	}
	let mut fields = vec![
		("args".into(), tg::Value::Array(args)),
		("env".into(), tg::Value::Map(env)),
		("executable".into(), tg::Value::Map(executable)),
		("host".into(), object.host.clone().into()),
	];
	if let Some(cwd) = &object.cwd {
		fields.push(("cwd".into(), cwd.display().to_string().into()));
	}
	if let Some(stdin) = &object.stdin {
		fields.push(("stdin".into(), tg::Value::Object(stdin.clone().into())));
	}
	if let Some(user) = &object.user {
		fields.push(("user".into(), user.clone().into()));
	}
	fields
}

fn extend_process_log_line(line: &mut Vec<u8>, segment: &[u8], limit: usize) {
	if segment.len() >= limit {
		line.clear();
		line.extend_from_slice(&segment[segment.len() - limit..]);
		return;
	}
	let excess = line
		.len()
		.saturating_add(segment.len())
		.saturating_sub(limit);
	if excess > 0 {
		line.drain(..excess);
	}
	line.extend_from_slice(segment);
}

async fn get_process_metadata_as_value(
	client: &impl tg::Instance,
	process: &tg::Process,
) -> tg::Result<tg::Value> {
	let Some(metadata) = process
		.try_get_metadata_with_instance(client, tg::process::metadata::Options::default())
		.await?
	else {
		return Ok(tg::Value::Null);
	};
	let node = [
		(
			"command".into(),
			subtree_to_value(&metadata.node.command_objects),
		),
		(
			"error".into(),
			subtree_to_value(&metadata.node.error_objects),
		),
		("log".into(), subtree_to_value(&metadata.node.log_objects)),
		(
			"output".into(),
			subtree_to_value(&metadata.node.output_objects),
		),
	]
	.into_iter()
	.collect();
	let node = tg::Value::Map(node);
	let subtree = [
		(
			"command".into(),
			subtree_to_value(&metadata.subtree.command_objects),
		),
		(
			"count".into(),
			metadata
				.subtree
				.count
				.map_or(tg::Value::Null, |n| n.to_f64().unwrap().into()),
		),
		(
			"error".into(),
			subtree_to_value(&metadata.subtree.error_objects),
		),
		(
			"log".into(),
			subtree_to_value(&metadata.subtree.log_objects),
		),
		(
			"output".into(),
			subtree_to_value(&metadata.subtree.output_objects),
		),
	]
	.into_iter()
	.collect();
	let subtree = tg::Value::Map(subtree);
	let metadata = [("node".into(), node), ("subtree".into(), subtree)]
		.into_iter()
		.collect();
	Ok(tg::Value::Map(metadata))
}

async fn get_object_metadata_as_value(
	client: &impl tg::Instance,
	object: impl Into<tg::Object>,
) -> tg::Result<tg::Value> {
	let object = object.into();
	let Some(metadata) = object
		.try_get_metadata_with_instance(client, tg::object::metadata::Options::default())
		.await?
	else {
		return Ok(tg::Value::Null);
	};
	Ok(object_metadata_as_value(&metadata))
}

fn object_metadata_as_value(metadata: &tg::object::Metadata) -> tg::Value {
	let node = [
		("size".into(), tg::bytes::format(metadata.node.size).into()),
		("solvable".into(), metadata.node.solvable.into()),
		("solved".into(), metadata.node.solved.into()),
	]
	.into_iter()
	.collect();
	let node = tg::Value::Map(node);
	let subtree = subtree_to_value(&metadata.subtree);
	let metadata = [("node".into(), node), ("subtree".into(), subtree)]
		.into_iter()
		.collect();
	tg::Value::Map(metadata)
}

fn subtree_to_value(subtree: &tg::object::metadata::Subtree) -> tg::Value {
	let subtree = [
		(
			"count".into(),
			subtree
				.count
				.map_or(tg::Value::Null, |n| n.to_f64().unwrap().into()),
		),
		(
			"depth".into(),
			subtree
				.depth
				.map_or(tg::Value::Null, |n| n.to_f64().unwrap().into()),
		),
		(
			"size".into(),
			subtree
				.size
				.map_or(tg::Value::Null, |n| tg::bytes::format(n).into()),
		),
		(
			"solvable".into(),
			subtree.solvable.map_or(tg::Value::Null, tg::Value::from),
		),
		(
			"solved".into(),
			subtree.solved.map_or(tg::Value::Null, tg::Value::from),
		),
	]
	.into_iter()
	.collect();
	tg::Value::Map(subtree)
}

#[cfg(test)]
mod tests {
	use {
		super::{Display, Find, Indicator, Inline, Tree, extend_process_log_line},
		ratatui::prelude::*,
		tangram_client::prelude::*,
	};

	#[test]
	fn breadcrumbs_keep_the_first_and_current_root() {
		use unicode_width::UnicodeWidthStr as _;
		let names = ["root", "packages", "client", "build"].map(str::to_owned);
		assert_eq!(
			super::breadcrumb(&names, 64),
			"root › packages › client › build"
		);
		assert_eq!(super::breadcrumb(&names, 18), "root › ... › build");
		assert_eq!(super::shorten("pcs_…0123456789", 9), "pcs_…6789");
		let names = ["工具", "packages", "client", "編譯"].map(str::to_owned);
		for width in 0..60 {
			assert!(super::breadcrumb(&names, width).width() <= width);
		}
	}

	#[tokio::test]
	async fn clicks_select_rows_and_toggle_disclosures() {
		use crossterm::event::{Event, KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
		let local = tokio::task::LocalSet::new();
		let _guard = local.enter();
		let client = tg::Client::new(tg::Arg::default()).unwrap();
		let process = || {
			tg::Named::with_node(super::Item::Process(tg::Process::new(
				tg::process::Id::new(),
				tg::process::Options::default(),
			)))
		};
		let options = super::Options {
			expand_processes: true,
			..Default::default()
		};
		let mut tree = Tree::new(&client, process(), options);
		tree.set_visibility(true, false);
		let root = tree.selected.clone();
		let item = process();
		let child = Tree::create_node(&client, &root, None, Some(item.clone()));
		let weak = std::rc::Rc::downgrade(&child);
		root.borrow_mut().children.push(child);
		let (sender, receiver): (super::NodeUpdateSender, _) = std::sync::mpsc::channel();
		root.borrow_mut().subscription.as_mut().unwrap().receiver = receiver;

		let area = Rect::new(3, 2, 60, 4);
		tree.render(area, &mut Buffer::empty(area));
		let click = |column, row| {
			Event::Mouse(MouseEvent {
				column,
				kind: MouseEventKind::Down(MouseButton::Left),
				modifiers: KeyModifiers::NONE,
				row,
			})
		};
		// Select the child and collapse its parent.
		tree.ensure_root_selected();
		tree.handle(&click(16, 3));
		assert!(!std::rc::Rc::ptr_eq(&root, &tree.selected));
		assert!(tree.take_selection_changed());
		assert!(!tree.take_selection_changed());
		tree.handle(&click(area.x, area.y));
		assert_eq!(root.borrow().expanded, Some(false));
		assert!(root.borrow().expansion.is_none());
		assert!(weak.upgrade().is_none());
		sender.send(Box::new(|_| {})).unwrap();
		tree.handle(&click(area.x, area.y));
		assert_eq!(root.borrow().expanded, Some(true));
		assert!(root.borrow().expansion.is_some());
		let child = Tree::create_node(&client, &root, None, Some(item));
		assert!(child.borrow().expansion.is_some());
	}

	#[tokio::test]
	async fn collapsing_a_group_cancels_its_stream_and_discards_pending_updates() {
		let local = tokio::task::LocalSet::new();
		local
			.run_until(async {
				let client = tg::Client::new(tg::Arg::default()).unwrap();
				let process =
					tg::Process::new(tg::process::Id::new(), tg::process::Options::default());
				let root = tg::Named::with_node(super::Item::Process(process));
				let mut tree = Tree::new(&client, root, super::Options::default());
				tree.set_visibility(true, false);
				let parent = tree.selected.clone();
				let group = Tree::create_node(&client, &parent, None, None);
				parent.borrow_mut().children.push(group.clone());

				// Hold a pending read with a queued update until the group is collapsed.
				let (sender, receiver): (super::NodeUpdateSender, _) = std::sync::mpsc::channel();
				let (pending, canceled) = tokio::sync::oneshot::channel::<()>();
				let (started, ready) = tokio::sync::oneshot::channel();
				let task = super::Task::spawn_local(move |_| async move {
					let _pending = pending;
					started.send(()).unwrap();
					std::future::pending::<()>().await;
				});
				ready.await.unwrap();
				sender.send(Box::new(|_| panic!("stale child"))).unwrap();
				{
					let mut group = group.borrow_mut();
					group.title = "children".into();
					group.expanded = Some(true);
					group.expansion = Some(super::Request {
						receiver,
						_task: task,
					});
				}
				// Reopen the group before draining the tree's updates.
				tree.select(group);
				tree.collapse();
				tree.expand();
				tree.update();
				assert!(sender.send(Box::new(|_| {})).is_err());
				assert!(parent.borrow().expansion.is_some());
				assert!(tree.selected.borrow().expansion.is_some());
				assert!(canceled.await.is_err());
			})
			.await;
	}

	#[tokio::test]
	async fn hidden_trees_follow_only_the_selected_process_while_a_pane_needs_it() {
		use crate::{Pane, Viewer};
		let local = tokio::task::LocalSet::new();
		let _guard = local.enter();
		let client = tg::Client::new(tg::Arg::default()).unwrap();
		let process = || {
			let process = tg::Process::new(tg::process::Id::new(), tg::process::Options::default());
			tg::Named::with_node(super::Item::Process(process))
		};
		let (_sender, receiver) = tokio::sync::oneshot::channel();
		let mut viewer =
			Viewer::new(&client, process(), receiver, super::Options::default()).unwrap();
		let area = Rect::new(0, 0, 80, 24);
		let mut buffer = Buffer::empty(area);
		let root = viewer.tree.selected.clone();

		// Start with the tree hidden.
		viewer.panes.hide(true);
		viewer.render(area, &mut buffer);
		assert!(root.borrow().expansion.is_none());
		assert!(root.borrow().subscription.is_some());

		// Select an expanded child and start loading its row.
		viewer.panes.show(Pane::Tree);
		viewer.render(area, &mut buffer);
		let child = Tree::create_node(&client, &root, None, Some(process()));
		root.borrow_mut().children.push(child.clone());
		viewer.tree.select(child.clone());
		viewer.tree.expand();
		child.borrow_mut().set_status(tg::process::Status::Started);
		viewer.update();
		viewer.render(area, &mut buffer);
		assert!(child.borrow().details.is_some());

		// Zoom the data pane and then cover it with help.
		viewer.panes.focus = Pane::Data;
		viewer.panes.zoom();
		viewer.render(area, &mut buffer);
		assert!(root.borrow().subscription.is_none());
		assert!(root.borrow().expansion.is_none());
		assert!(child.borrow().subscription.is_some());
		assert!(child.borrow().details.is_none());
		assert!(child.borrow().expansion.is_none());
		viewer.show_help = true;
		viewer.render(area, &mut buffer);
		assert!(child.borrow().subscription.is_none());

		// Restore the original tree without losing the selection.
		viewer.show_help = false;
		viewer.panes.zoom();
		viewer.render(area, &mut buffer);
		assert!(std::rc::Rc::ptr_eq(&viewer.tree.selected, &child));
		assert_eq!(root.borrow().children.len(), 1);
		assert!(root.borrow().expansion.is_some());
		assert!(child.borrow().expansion.is_some());
		assert!(child.borrow().details.is_some());
		assert!(child.borrow().subscription.is_some());
	}

	#[tokio::test]
	async fn pushing_a_subtree_pauses_only_the_other_branches() {
		let local = tokio::task::LocalSet::new();
		let _guard = local.enter();
		let client = tg::Client::new(tg::Arg::default()).unwrap();
		let process = || {
			let process = tg::Process::new(tg::process::Id::new(), tg::process::Options::default());
			tg::Named::with_node(super::Item::Process(process))
		};
		let options = super::Options {
			expand_processes: true,
			..Default::default()
		};
		let mut tree = Tree::new(&client, process(), options);
		tree.set_visibility(true, false);
		let root = tree.selected.clone();
		let child = Tree::create_node(&client, &root, None, Some(process()));
		let sibling = Tree::create_node(&client, &root, None, Some(process()));
		root.borrow_mut()
			.children
			.extend([child.clone(), sibling.clone()]);
		tree.select(child.clone());
		tree.scroll = (1, 3);
		let (sender, receiver): (super::NodeUpdateSender, _) = std::sync::mpsc::channel();
		child.borrow_mut().expansion.as_mut().unwrap().receiver = receiver;

		tree.push();
		assert!(root.borrow().expansion.is_none());
		assert!(sibling.borrow().subscription.is_none());
		assert!(sibling.borrow().expansion.is_none());
		sender.send(Box::new(|_| {})).unwrap();
		tree.pop();
		sender.send(Box::new(|_| {})).unwrap();
		assert_eq!(tree.scroll, (1, 3));
		assert!(std::rc::Rc::ptr_eq(&tree.selected, &child));
		assert!(root.borrow().expansion.is_some());
		assert!(sibling.borrow().subscription.is_some());
		assert!(sibling.borrow().expansion.is_some());
	}

	#[tokio::test]
	async fn finishing_a_process_does_not_reset_its_panes() {
		let local = tokio::task::LocalSet::new();
		let _guard = local.enter();
		let client = tg::Client::new(tg::Arg::default()).unwrap();
		let process = tg::Process::new(tg::process::Id::new(), tg::process::Options::default());
		let root = tg::Named::with_node(super::Item::Process(process));
		let mut tree = Tree::new(&client, root, super::Options::default());
		tree.set_visibility(true, false);
		tree.ensure_root_selected();
		tree.selected
			.borrow_mut()
			.set_status(tg::process::Status::Started);

		let update = |node: std::rc::Rc<std::cell::RefCell<super::Node>>| {
			node.borrow_mut().set_status(tg::process::Status::Finished);
		};
		let (sender, receiver): (super::NodeUpdateSender, _) = std::sync::mpsc::channel();
		tree.selected
			.borrow_mut()
			.subscription
			.as_mut()
			.unwrap()
			.receiver = receiver;
		sender.send(Box::new(update)).unwrap();
		assert!(tree.update());
		assert!(tree.selected_process_finished());
		assert!(!tree.take_selection_changed());
	}

	#[tokio::test]
	async fn unfinished_processes_wrap_and_skip_finished_and_unknown_rows() {
		let local = tokio::task::LocalSet::new();
		let _guard = local.enter();
		let client = tg::Client::new(tg::Arg::default()).unwrap();
		let process = || {
			let process = tg::Process::new(tg::process::Id::new(), tg::process::Options::default());
			tg::Named::with_node(super::Item::Process(process))
		};
		let mut tree = Tree::new(&client, process(), super::Options::default());
		tree.set_visibility(true, false);
		let root = tree.selected.clone();
		for status in [
			Some(tg::process::Status::Queued),
			Some(tg::process::Status::Finished),
			None,
			Some(tg::process::Status::Started),
			Some(tg::process::Status::Queued),
		] {
			let child = Tree::create_node(&client, &root, None, Some(process()));
			child.borrow_mut().status = status;
			root.borrow_mut().children.push(child);
		}

		// Cycle through the unfinished processes in both directions.
		for (backwards, index) in [
			(false, 0),
			(false, 3),
			(false, 4),
			(false, 0),
			(true, 4),
			(true, 3),
			(true, 0),
		] {
			assert!(tree.find(Find::Unfinished { backwards }));
			assert!(std::rc::Rc::ptr_eq(
				&tree.selected,
				&root.borrow().children[index]
			));
		}

		// Keep the selection when no unfinished process remains.
		for child in &root.borrow().children {
			child.borrow_mut().set_status(tg::process::Status::Finished);
		}
		assert!(!tree.find(Find::Unfinished { backwards: true }));
		assert!(std::rc::Rc::ptr_eq(
			&tree.selected,
			&root.borrow().children[0]
		));
	}

	#[tokio::test]
	async fn toggling_successes_preserves_active_and_failed_paths() {
		let local = tokio::task::LocalSet::new();
		let _guard = local.enter();
		let client = tg::Client::new(tg::Arg::default()).unwrap();
		let process = || {
			let process = tg::Process::new(tg::process::Id::new(), tg::process::Options::default());
			tg::Named::with_node(super::Item::Process(process))
		};
		let mut tree = Tree::new(&client, process(), super::Options::default());
		tree.set_visibility(true, false);
		let root = tree.selected.clone();
		let parent = Tree::create_node(&client, &root, None, Some(process()));
		root.borrow_mut().children.push(parent.clone());
		parent.borrow_mut().expand(&client);
		let child = Tree::create_node(&client, &parent, None, Some(process()));
		parent.borrow_mut().children.push(child.clone());
		parent.borrow_mut().indicator = Some(Indicator::Succeeded);
		child.borrow_mut().indicator = Some(Indicator::Started);
		tree.select(child.clone());

		// Keep the path to the active child.
		tree.toggle_successes();
		assert_eq!(tree.nodes().len(), 3);
		assert!(std::rc::Rc::ptr_eq(&tree.selected, &child));

		// Move the selection to the root when the branch succeeds.
		child.borrow_mut().indicator = Some(Indicator::Succeeded);
		tree.reconcile_selection();
		assert_eq!(tree.nodes().len(), 1);
		assert!(std::rc::Rc::ptr_eq(&tree.selected, &root));
		tree.toggle_successes();
		assert_eq!(tree.nodes().len(), 3);

		// Wrap backwards through failures in the expanded tree.
		for node in [&root, &parent, &child] {
			node.borrow_mut().indicator = Some(Indicator::Failed);
		}
		assert!(tree.find(Find::Failure { backwards: true }));
		assert!(std::rc::Rc::ptr_eq(&tree.selected, &child));

		// Keep failures reachable with the filter enabled.
		tree.select(root.clone());
		parent.borrow_mut().indicator = Some(Indicator::Succeeded);
		tree.toggle_successes();
		assert!(tree.find(Find::Failure { backwards: false }));
		assert!(std::rc::Rc::ptr_eq(&tree.selected, &child));
	}

	#[tokio::test]
	async fn ancestor_mode_keeps_the_current_root() {
		use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
		let local = tokio::task::LocalSet::new();
		let _guard = local.enter();
		let client = tg::Client::new(tg::Arg::default()).unwrap();
		let process = || {
			let process = tg::Process::new(tg::process::Id::new(), tg::process::Options::default());
			tg::Named::with_node(super::Item::Process(process))
		};
		let (_sender, receiver) = tokio::sync::oneshot::channel();
		let mut viewer =
			crate::Viewer::new(&client, process(), receiver, super::Options::default()).unwrap();
		let toggle = Event::Key(KeyEvent::new(KeyCode::Char('a'), KeyModifiers::NONE));
		viewer.tree.set_visibility(true, false);
		let root = viewer.tree.selected.clone();
		let child = Tree::create_node(&client, &root, None, Some(process()));
		root.borrow_mut().children.push(child.clone());
		viewer.tree.select(child.clone());

		// Toggle from a child and keep the original root.
		viewer.handle(&toggle);
		assert!(viewer.tree.ancestor_mode());
		assert_eq!(viewer.tree.selected.borrow().title, root.borrow().title);
		assert_eq!(viewer.tree.nodes().len(), 1);
		assert!(root.borrow().expansion.is_none());
		assert!(viewer.tree.selected.borrow().expansion.is_some());
		viewer.handle(&toggle);
		assert!(!viewer.tree.ancestor_mode());
		assert!(std::rc::Rc::ptr_eq(&viewer.tree.selected, &root));
		assert_eq!(viewer.tree.nodes().len(), 2);

		// Toggle after pushing the child and pop back into the original tree.
		viewer.tree.select(child.clone());
		viewer.tree.push();
		viewer.handle(&toggle);
		assert_eq!(viewer.tree.selected.borrow().title, child.borrow().title);
		viewer.tree.pop();
		assert!(!viewer.tree.ancestor_mode());
		assert!(std::rc::Rc::ptr_eq(&viewer.tree.selected, &child));
	}

	#[tokio::test]
	async fn modes_preserve_selection_and_independent_expansion() {
		let local = tokio::task::LocalSet::new();
		let _guard = local.enter();
		let client = tg::Client::new(tg::Arg::default()).unwrap();
		let process = || {
			let process = tg::Process::new(tg::process::Id::new(), tg::process::Options::default());
			tg::Named::with_node(super::Item::Process(process))
		};
		let mut tree = Tree::new(&client, process(), super::Options::default());
		tree.set_visibility(true, false);
		assert_eq!(tree.title(80), "Tree (processes)");
		let area = Rect::new(0, 0, 60, 3);
		let mut buffer = Buffer::empty(area);
		tree.render(area, &mut buffer);
		assert!(
			buffer.content()[..60]
				.iter()
				.all(|cell| cell.bg == Color::Blue)
		);
		assert_eq!(buffer[(0, 1)].bg, Color::Reset);
		let id = tree.selected.borrow().title.clone();
		assert_eq!(
			tree.selected.borrow().compact_title(10),
			format!("pcs_…{}", &id[id.len() - 5..])
		);
		let root = tree.selected.clone();
		let mut item = process();
		item.name.custom = Some("compile".into());
		let child = Tree::create_node(&client, &root, None, Some(item.clone()));
		root.borrow_mut().children.push(child);
		tree.search = super::Search::new("compile".into());
		assert!(tree.find(Find::Search { backwards: false }));
		tree.expand();
		let selected = tree.selected.clone();
		tree.toggle();
		assert!(root.borrow().subscription.is_none());
		assert!(root.borrow().expansion.is_none());
		assert!(selected.borrow().subscription.is_none());
		assert!(selected.borrow().expansion.is_none());
		assert_eq!(tree.title(80), "Tree (graph)");

		// Deliver the matching process after switching modes.
		let graph = tree.selected.clone();
		let child = Tree::create_node(&client, &graph, None, Some(item));
		graph.borrow_mut().children.push(child);
		tree.follow_selection();
		assert_eq!(tree.selected.borrow().title, "compile");
		assert_eq!(tree.selected.borrow().expanded, Some(false));
		tree.toggle();
		assert!(graph.borrow().subscription.is_none());
		assert!(graph.borrow().expansion.is_none());
		assert!(root.borrow().subscription.is_some());
		assert!(root.borrow().expansion.is_some());
		assert!(selected.borrow().subscription.is_some());
		assert!(selected.borrow().expansion.is_some());
		assert_eq!(tree.selected.borrow().title, "compile");
		assert_eq!(tree.selected.borrow().expanded, Some(true));
	}

	#[test]
	fn clips_styled_text_at_grapheme_boundaries() {
		let line = Display {
			children: Vec::new(),
			log: None,
			priority: 1,
			title: Line::from(vec![Indicator::Failed.span(0), " 界x".bold()]),
		};
		let frame = Inline {
			rows: line.rows(4, 1),
			..Default::default()
		};
		assert_eq!(frame.render(4), "\x1b[31m✗\x1b[0m\x1b[1m 界\x1b[0m");
	}

	#[test]
	fn keeps_active_processes_and_failures_when_space_is_limited() {
		let children =
			[("done", 1), ("active", 2), ("failed", 3)].map(|(title, priority)| Display {
				children: Vec::new(),
				log: None,
				priority,
				title: Line::raw(title),
			});
		let process = tg::Process::new(tg::process::Id::new(), tg::process::Options::default());
		let log = Some(process);
		let root = Display {
			children: children.into(),
			log,
			priority: 3,
			title: Line::raw("root"),
		};
		let frame = Inline {
			rows: root.rows(32, 4),
			..Default::default()
		};
		let frame = frame.render(32);
		assert_eq!(frame.lines().count(), 4);
		assert!(frame.contains("root") && frame.contains("active") && frame.contains("failed"));
		assert!(frame.contains("2 more lines"));
		assert!(!frame.contains("done") && !frame.contains("log"));
	}

	#[tokio::test]
	async fn inline_log_views_follow_visible_rows() {
		let local = tokio::task::LocalSet::new();
		let _guard = local.enter();
		let client = tg::Client::new(tg::Arg::default()).unwrap();
		let id = tg::process::Id::new();
		let process = tg::Process::new(id.clone(), tg::process::Options::default());
		let item = tg::Named::with_node(super::Item::Process(process));
		let options = super::Options {
			expand_processes: true,
			inline: true,
			..Default::default()
		};
		let tree = Tree::new(&client, item, options);
		let mut frame = Inline::default();
		tree.selected.borrow_mut().has_log = true;

		// Skip ineligible processes and lines clipped by the terminal.
		for indicator in [
			Indicator::Queued,
			Indicator::Succeeded,
			Indicator::Canceled,
			Indicator::Error,
		] {
			tree.selected.borrow_mut().indicator = Some(indicator);
			frame.update(&tree, 80, 24);
			assert!(frame.logs.is_empty());
		}
		tree.selected.borrow_mut().indicator = Some(Indicator::Started);
		for (columns, rows) in [(80, 0), (80, 1), (2, 24)] {
			frame.update(&tree, columns, rows);
			assert!(frame.logs.is_empty());
		}

		// Preserve the same read across redraws and a transition to failure.
		frame.update(&tree, 80, 2);
		frame.logs[&id].line.replace(Some("message".to_owned()));
		tree.selected
			.borrow_mut()
			.set_status(tg::process::Status::Finished);
		frame.update(&tree, 80, 24);
		assert!(frame.render(80).contains("message"));
		tree.selected.borrow_mut().indicator = Some(Indicator::Failed);
		frame.update(&tree, 80, 24);
		assert!(frame.render(80).contains("message"));

		// Drop the view when its row disappears and open a new one when it returns.
		frame.update(&tree, 80, 1);
		assert!(frame.logs.is_empty());
		frame.update(&tree, 80, 24);
		assert!(frame.logs.contains_key(&id));
		assert!(!frame.render(80).contains("message"));
		tree.selected.borrow_mut().indicator = Some(Indicator::Succeeded);
		frame.update(&tree, 80, 24);
		assert!(frame.logs.is_empty());
	}

	#[test]
	fn process_log_line_retains_only_the_suffix() {
		let limit = 16 * 1024;
		let mut line = vec![b'a'; limit - 1];
		extend_process_log_line(&mut line, b"bc", limit);
		assert_eq!(line.len(), limit);
		assert_eq!(&line[line.len() - 2..], b"bc");

		extend_process_log_line(&mut line, &vec![b'd'; limit + 1], limit);
		assert_eq!(line, vec![b'd'; limit]);
	}
}
