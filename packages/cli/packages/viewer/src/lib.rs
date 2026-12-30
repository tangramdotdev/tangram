use {
	self::{
		data::Data,
		help::Help,
		log::Log,
		panes::{Pane, Panes},
		search::Search,
		tree::{Find, Inline, Tree},
	},
	anstream::println,
	crossterm::{
		self as ct,
		event::{KeyCode as Key, KeyModifiers},
	},
	futures::TryStreamExt as _,
	num::ToPrimitive as _,
	ratatui::{self as tui, prelude::*},
	std::{
		io::{IsTerminal as _, Write as _},
		os::fd::AsRawFd,
		path::Path,
		time::Duration,
	},
	tangram_client::prelude::*,
	tangram_futures::task::Stopper,
	tangram_util::tty::Frame as TerminalFrame,
};

mod data;
mod help;
mod item;
mod log;
mod panes;
mod search;
mod tree;
mod util;

pub struct Viewer {
	client: tg::Client,
	config: tangram_cli_core::config::Viewer,
	data: Option<Data>,
	data_settings: data::Settings,
	exit: tokio::sync::oneshot::Receiver<()>,
	exited: bool,
	help: Help,
	log: Option<Log>,
	message: String,
	panes: Panes,
	quit: bool,
	render_interval: Duration,
	search: Option<String>,
	show_help: bool,
	signals: Signals,
	tree: Tree,
	tree_finished: bool,
}

#[derive(Clone, Debug, derive_more::TryUnwrap)]
pub enum Item {
	Group(tg::group::get::Output),
	Id(tg::Id),
	Organization(tg::organization::get::Output),
	Process(tg::Process),
	Sandbox(tg::Sandbox),
	Tag(tg::Tag),
	User(tg::user::get::Output),
	Value(tg::Value),
}

#[derive(Clone, Debug, Default)]
pub struct Options {
	pub ancestors: bool,
	pub collapse_process_children: bool,
	pub config: tangram_cli_core::config::Viewer,
	pub depth: Option<u32>,
	pub expand_groups: bool,
	pub expand_metadata: bool,
	pub expand_objects: bool,
	pub expand_organizations: bool,
	pub expand_processes: bool,
	pub expand_sandboxes: bool,
	pub expand_tags: bool,
	pub expand_users: bool,
	pub expand_values: bool,
	pub graph: bool,
	pub inline: bool,
	pub location: Option<tg::Location>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Outcome {
	Finished,
	Interrupt,
	Quit,
	Terminate,
}

struct CursorGuard(Option<std::fs::File>);

struct Signals {
	interrupt: tokio::signal::unix::Signal,
	terminate: tokio::signal::unix::Signal,
}

struct TerminalSession {
	alternate_screen: bool,
	mouse_capture: bool,
	raw_mode: bool,
	terminal: tui::Terminal<tui::backend::CrosstermBackend<TerminalFrame>>,
	tty: std::fs::File,
}

impl Viewer {
	pub fn new(
		client: &tg::Client,
		root: tg::Named<Item>,
		exit: tokio::sync::oneshot::Receiver<()>,
		options: Options,
	) -> tg::Result<Self> {
		// Install the signal handlers.
		let signals = Signals::new()?;

		// Create the views.
		let render_interval = options.config.render_interval;
		let layout = options.config.layout.unwrap_or_default();
		let config = options.config;

		let tree = Tree::new(client, root, options);
		let tree_finished = tree.is_finished();
		let viewer = Self {
			client: client.clone(),
			config,
			data: None,
			data_settings: data::Settings::default(),
			exit,
			exited: false,
			help: Help::default(),
			log: None,
			message: String::new(),
			panes: Panes::new(layout),
			quit: false,
			render_interval,
			search: None,
			show_help: false,
			signals,
			tree,
			tree_finished,
		};

		Ok(viewer)
	}

	pub async fn run_fullscreen(
		&mut self,
		stopper: Stopper,
		alternate_screen: bool,
		config_path: Option<&Path>,
	) -> tg::Result<Outcome> {
		// Create the terminal.
		let Some(tty) = tangram_util::tty::open_controlling_tty() else {
			return self.run_inline(stopper, true).await;
		};
		let tty_fd = tty.as_raw_fd();
		if !tangram_util::tty::is_foreground_controlling_tty(tty_fd) {
			return self.run_inline(stopper, true).await;
		}

		// Set up the terminal session and select the root.
		let mut terminal = TerminalSession::new(tty, alternate_screen)?;
		self.tree.ensure_root_selected();

		// Create the event stream.
		let mut events = ct::event::EventStream::new();
		let layout = self.panes.settings();

		// Run the event loop.
		let mut dirty = true;
		let result = loop {
			// Stop when requested.
			if stopper.stopped() {
				break Ok(Outcome::Finished);
			}

			// Apply pending updates.
			dirty |= self.update();

			// Render a frame.
			if dirty || !self.tree.is_finished() {
				if let Err(error) = terminal.draw(self) {
					break Err(tg::error!(!error, "failed to render the frame"));
				}
				dirty = false;
			}

			// Exit after rendering the final frame.
			if let Some(outcome) = self.outcome() {
				break Ok(outcome);
			}

			// Wait for and handle an event.
			let sleep = tokio::time::sleep(self.render_interval);
			tokio::select! {
				outcome = self.signals.recv() => {
					break outcome;
				},
				result = events.try_next() => {
					match result {
						Err(error) => {
							break Err(tg::error!(!error, "failed to poll for an event"));
						},
						Ok(None) => {
							break Ok(Outcome::Finished);
						},
						Ok(Some(event)) => {
							self.handle(&event);
							dirty = true;
						},
					}
				},
				() = sleep => (),
			}
		};

		// Restore the terminal before reporting the outcome.
		self.hide_data();
		self.log = None;
		self.tree.set_visibility(false, false);
		drop(terminal);
		let settings = self.panes.settings();
		if settings != layout
			&& let Some(path) = config_path
			&& let Err(error) = settings.save(path)
		{
			tracing::warn!(%error, "failed to save the viewer layout");
		}

		result
	}

	pub async fn run_inline(&mut self, stopper: Stopper, print_final: bool) -> tg::Result<Outcome> {
		self.tree.set_visibility(true, false);

		// Restore the cursor if the viewer exits before the last frame.
		let tty = if self.tree.has_process() && std::io::stderr().is_terminal() {
			tangram_util::tty::open_controlling_tty()
				.filter(|tty| tangram_util::tty::is_foreground_controlling_tty(tty.as_raw_fd()))
		} else {
			None
		};
		let mut cursor_guard = CursorGuard(tty);

		// Run the render loop.
		let mut frame = Inline::default();
		let mut printing = false;
		let outcome = loop {
			self.update();
			if stopper.stopped() {
				break Outcome::Finished;
			}

			// Open any failed logs that become visible only in the final, unbounded tree.
			if self.tree.is_finished() {
				if !print_final || printing {
					break Outcome::Finished;
				}
				printing = true;
				frame.update(&self.tree, usize::MAX, usize::MAX);
				if self.tree.is_finished() {
					break Outcome::Finished;
				}
			}

			// Keep log views only for rows that fit in the current terminal.
			if !printing {
				if let Some(tty) = cursor_guard.0.as_mut()
					&& let Some(size) = tangram_util::tty::get_tty_size(tty.as_raw_fd())
				{
					let columns = usize::from(size.cols);
					frame.update(&self.tree, columns, usize::from(size.rows));
					render_inline_frame(tty, &frame.render(columns))?;
				} else {
					frame = Inline::default();
					self.tree.clear_guards();
				}
			}

			// Wait for the task to be stopped, a change, or a timeout.
			let sleep = tokio::time::sleep(self.render_interval);
			tokio::select! {
				outcome = self.signals.recv() => {
					break outcome?;
				},
				() = stopper.wait() => (),
				() = self.tree.changed() => (),
				() = sleep => (),
			};
		};

		// Replace the live display with the final tree when stdout shares the terminal.
		let mut tree = print_final.then(|| frame.render(usize::MAX));
		if let Some(tty) = cursor_guard.0.as_mut() {
			let mut frame = TerminalFrame::new(true);
			ct::queue!(
				frame,
				ct::cursor::MoveToColumn(0),
				ct::terminal::Clear(ct::terminal::ClearType::FromCursorDown),
				ct::cursor::Show
			)
			.map_err(|error| tg::error!(!error, "failed to write to the terminal"))?;
			if tangram_util::tty::is_foreground_controlling_tty(libc::STDOUT_FILENO)
				&& let Some(tree) = tree.take()
			{
				let choice = anstream::stdout().current_choice();
				let mut writer = anstream::AutoStream::new(frame.buffer(), choice);
				writeln!(writer, "{tree}").unwrap();
			}
			frame
				.write_to(tty)
				.map_err(|error| tg::error!(!error, "failed to write to the terminal"))?;
			cursor_guard.0 = None;
		}

		// Preserve the final tree on redirected stdout.
		if let Some(tree) = tree {
			println!("{tree}");
		}

		Ok(outcome)
	}

	fn hide_data(&mut self) {
		if let Some(data) = self.data.take() {
			self.data_settings = data.display.settings;
		}
	}

	pub fn render(&mut self, area: Rect, buffer: &mut tui::buffer::Buffer) {
		if self.show_help {
			self.hide_data();
			self.log = None;
			self.tree.set_visibility(false, false);
			self.help.render(area, buffer);
			return;
		}
		let [body, footer] =
			Layout::vertical([Constraint::Fill(1), Constraint::Length(1)]).areas(area);
		self.panes.layout(body, self.tree.process_selected());
		let pane_area = |pane| {
			self.panes
				.area(pane)
				.filter(|area| area.width > 2 && area.height > 2)
		};
		let tree_area = pane_area(Pane::Tree);
		let data_area = pane_area(Pane::Data);
		let log_area = pane_area(Pane::Log);
		self.tree.set_visibility(
			tree_area.is_some(),
			data_area.is_some() || log_area.is_some(),
		);
		if self.tree.take_selection_changed() {
			self.hide_data();
			self.log = None;
		}
		if let Some(area) = tree_area {
			let title = self.tree.title(usize::from(area.width.saturating_sub(4)));
			let area =
				render_block_and_get_area(&title, self.panes.focus == Pane::Tree, area, buffer);
			self.tree.render(area, buffer);
		}
		if let Some(area) = data_area {
			let data = self.data.get_or_insert_with(|| {
				Data::new(
					&self.client,
					self.tree.selection(),
					self.config,
					self.data_settings,
				)
			});
			let title = data.display.title();
			let title = self.pane_title(&title, area);
			render_block_and_get_area(&title, self.panes.focus == Pane::Data, area, buffer);
			self.data.as_mut().unwrap().display.render(area, buffer);
		} else {
			self.hide_data();
		}
		if let Some(area) = log_area {
			if self.log.is_none()
				&& let Some(process) = self.tree.selected_process()
			{
				self.log = Some(Log::new(&self.client, &process, self.config.log_page_size));
			}
			let title = self.log.as_ref().map_or("Log (none)", |log| {
				log.title(self.tree.selected_process_finished())
			});
			let title = self.pane_title(title, area);
			let area =
				render_block_and_get_area(&title, self.panes.focus == Pane::Log, area, buffer);
			if let Some(log) = &self.log {
				log.render(area, buffer);
			}
		} else {
			self.log = None;
		}
		self.footer(usize::from(footer.width))
			.render(footer, buffer);
	}

	fn pane_title(&self, title: &str, area: Rect) -> String {
		let available = usize::from(area.width).saturating_sub(title.chars().count() + 7);
		if self.panes.zoomed && available > 0 {
			format!("{title} · {}", self.tree.selected_title(available))
		} else {
			title.to_owned()
		}
	}

	fn search_status(&self) -> Option<String> {
		match self.panes.focus {
			Pane::Data => self
				.data
				.as_ref()
				.and_then(|data| data.display.search.as_ref())
				.map(Search::status),
			Pane::Log => self.log.as_ref().and_then(Log::search_status),
			Pane::Tree => self.tree.search.as_ref().map(Search::status),
		}
	}

	fn footer(&self, width: usize) -> Line<'_> {
		if let Some(search) = &self.search {
			return Line::from(vec![" /".cyan(), Span::raw(search), "▏".cyan()]);
		}
		if !self.message.is_empty() {
			return Line::from(self.message.as_str().yellow());
		}
		let mut line = Line::default();
		let searching = self.search_status();
		if let Some(status) = &searching {
			let status = tangram_cli_core::progress::clip(status, (width / 2).max(6));
			line.push_span(format!(" {status}").yellow());
		}
		// Reserve room for the help and quit shortcuts.
		let help = Line::from(vec![" ? ".bold(), "help".dim()]);
		let quit = Line::from(vec![" q ".bold(), "quit".dim()]);
		let mut used = line.width() + help.width() + quit.width();
		let mut hint = |key: &'static str, action: &'static str| {
			let key = format!(" {key} ").bold();
			let action = action.dim();
			let size = key.width() + action.width();
			if used + size <= width {
				used += size;
				line.push_span(key);
				line.push_span(action);
			}
		};
		if searching.is_some() {
			hint("n/N", "match");
			hint("Esc", "clear");
		} else {
			hint("/", "search");
		}
		match self.panes.focus {
			Pane::Data => {
				hint("↑↓", "scroll");
				hint(
					"r",
					if self
						.data
						.as_ref()
						.map_or(self.data_settings.raw, |data| data.display.settings.raw)
					{
						"data"
					} else {
						"raw"
					},
				);
				if let Some(action) = self
					.data
					.as_ref()
					.and_then(|data| data.display.format_hint())
				{
					hint("p", action);
				}
				if let Some(action) = self
					.data
					.as_ref()
					.and_then(|data| data.display.section_hint())
				{
					hint("m", action);
				}
				hint("y", "yank");
			},
			Pane::Log => {
				if self.log.is_some() {
					hint(
						"G",
						if self.tree.selected_process_finished() {
							"end"
						} else {
							"follow"
						},
					);
				}
			},
			Pane::Tree => {
				hint(
					"a",
					if self.tree.ancestor_mode() {
						"descendant mode"
					} else {
						"ancestor mode"
					},
				);
				if !self.tree.ancestor_mode()
					&& (self.tree.process_root() || self.tree.process_selected())
				{
					hint("t", "tree");
				}
				if self.tree.process_tree() {
					hint("S", self.tree.successes_hint());
					hint("f/F", "failure");
					hint("u/U", "unfinished");
				}
				hint("↵", "push");
				hint("⌫", "pop");
			},
		}
		hint("Tab", "focus");
		hint("z", if self.panes.zoomed { "restore" } else { "zoom" });
		hint(
			if self.tree.process_selected() {
				"123"
			} else {
				"12"
			},
			"select",
		);
		hint("H", "hide");
		if used <= width {
			line.spans.extend(help.spans);
		}
		if line.width() + quit.width() <= width {
			line.spans.extend(quit.spans);
		}

		line
	}

	fn start_search(&mut self, search: Option<Search>) {
		match self.panes.focus {
			Pane::Data => {
				if let Some(data) = &mut self.data {
					data.display.start_search(search);
				}
			},
			Pane::Log => {
				if let Some(log) = &mut self.log {
					log.start_search(search);
				}
			},
			Pane::Tree => {
				self.tree.search = search;
				if self.tree.search.is_some() {
					self.tree.find(Find::Search { backwards: false });
				}
			},
		}
	}

	fn find(&mut self, backwards: bool) {
		match self.panes.focus {
			Pane::Data => {
				if let Some(data) = &mut self.data {
					data.display.find(backwards);
				}
			},
			Pane::Log => {
				if let Some(log) = &mut self.log {
					log.find(backwards);
				}
			},
			Pane::Tree => {
				self.tree.find(Find::Search { backwards });
			},
		}
	}

	pub fn handle(&mut self, event: &ct::event::Event) {
		if let ct::event::Event::Key(key) = event {
			self.message.clear();
			let code = key.code;
			if code == Key::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL) {
				// SAFETY: The viewer installs a SIGINT handler before entering raw mode.
				unsafe {
					libc::raise(libc::SIGINT);
				}
				return;
			}
			if let Some(query) = self.search.as_mut() {
				match code {
					Key::Char(c) => query.push(c),
					Key::Backspace => {
						query.pop();
					},
					Key::Enter => {
						let query = self.search.take().unwrap();
						self.start_search(Search::new(query));
					},
					Key::Esc => self.search = None,
					_ => (),
				}
				return;
			}
			if code == Key::Char('?') {
				self.show_help = !self.show_help;
				return;
			}
			if code == Key::Char('q') {
				self.quit = true;
				return;
			}
			if self.show_help {
				if code == Key::Esc {
					self.show_help = false;
				} else {
					self.help.handle(code);
				}
				return;
			}
			match code {
				Key::Char('/') => self.search = Some(String::new()),
				Key::Char('n' | 'N') if self.search_status().is_some() => {
					self.find(code == Key::Char('N'));
				},
				Key::Char('S') if self.tree.process_tree() => {
					self.panes.show(Pane::Tree);
					self.tree.toggle_successes();
				},
				Key::Char('f' | 'F') => {
					self.panes.show(Pane::Tree);
					if !self.tree.find(Find::Failure {
						backwards: code == Key::Char('F'),
					}) {
						self.message = " No failed process in the expanded tree".into();
					}
				},
				Key::Char('u' | 'U') => {
					self.panes.show(Pane::Tree);
					if !self.tree.find(Find::Unfinished {
						backwards: code == Key::Char('U'),
					}) {
						self.message = " No unfinished process in the expanded tree".into();
					}
				},
				Key::Char('a') => {
					self.panes.show(Pane::Tree);
					self.tree.toggle_direction();
				},
				Key::Char('t') if !self.tree.ancestor_mode() => {
					self.panes.show(Pane::Tree);
					self.tree.toggle();
				},
				Key::Char('r') if self.panes.focus == Pane::Data => {
					if let Some(data) = &mut self.data {
						data.display.toggle();
					} else {
						self.data_settings.raw = !self.data_settings.raw;
					}
				},
				Key::Esc if self.search_status().is_some() => self.start_search(None),
				Key::Esc if self.panes.zoomed => self.panes.zoom(),
				Key::Char('1') | Key::Esc => self.panes.show(Pane::Tree),
				Key::Char('2') => self.panes.show(Pane::Data),
				Key::Char('3') if self.tree.process_selected() => self.panes.show(Pane::Log),
				Key::Char('H') => self.panes.hide(self.tree.process_selected()),
				Key::Char('s') => self.panes.rotate(),
				Key::Char('z') => self.panes.zoom(),
				Key::Tab | Key::BackTab => self
					.panes
					.cycle(code == Key::BackTab, self.tree.process_selected()),
				_ => match self.panes.focus {
					Pane::Tree => self.tree.handle(event),
					Pane::Data => {
						if let Some(data) = &mut self.data {
							data.display.handle(code);
						}
					},
					Pane::Log => {
						if let Some(log) = &mut self.log {
							log.handle(code);
						}
					},
				},
			}
			return;
		}
		if self.show_help || self.search.is_some() {
			return;
		}
		// Route mouse input using the current pane boundaries.
		if let ct::event::Event::Mouse(mouse) = event {
			use ct::event::MouseEventKind as Mouse;
			let shift = mouse.modifiers.contains(KeyModifiers::SHIFT);
			match self.panes.mouse(*mouse) {
				Some(Pane::Tree) => self.tree.handle(event),
				Some(Pane::Data) => {
					let Some(data) = &mut self.data else {
						return;
					};
					match mouse.kind {
						Mouse::ScrollDown if shift => data.display.right(),
						Mouse::ScrollUp if shift => data.display.left(),
						Mouse::ScrollDown => data.display.down(),
						Mouse::ScrollUp => data.display.up(),
						Mouse::ScrollLeft => data.display.left(),
						Mouse::ScrollRight => data.display.right(),
						_ => (),
					}
				},
				Some(Pane::Log) => {
					if let Some(log) = &self.log {
						match mouse.kind {
							Mouse::ScrollDown => log.down(),
							Mouse::ScrollUp => log.up(),
							_ => (),
						}
					}
				},
				None => (),
			}
		}
	}

	pub fn update(&mut self) -> bool {
		let previous = self.tree.selected_status();
		let mut changed = self.tree.update();
		if let Some(data) = &mut self.data {
			if previous != self.tree.selected_status() {
				data.refresh();
			}
			changed |= data.update();
		}
		changed |= self.log.as_mut().is_some_and(Log::take_dirty);
		let tree_finished = self.tree.is_finished();
		changed |= self.tree_finished != tree_finished;
		self.tree_finished = tree_finished;

		changed
	}

	fn outcome(&mut self) -> Option<Outcome> {
		if !self.exited {
			self.exited = match self.exit.try_recv() {
				Err(tokio::sync::oneshot::error::TryRecvError::Closed) | Ok(()) => true,
				Err(tokio::sync::oneshot::error::TryRecvError::Empty) => false,
			};
		}
		if self.quit {
			Some(Outcome::Quit)
		} else if self.exited && self.tree.is_finished() {
			Some(Outcome::Finished)
		} else {
			None
		}
	}
}

impl Signals {
	fn new() -> tg::Result<Self> {
		let interrupt =
			tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
				.map_err(|error| tg::error!(!error, "failed to install the SIGINT handler"))?;
		let terminate =
			tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
				.map_err(|error| tg::error!(!error, "failed to install the SIGTERM handler"))?;

		Ok(Self {
			interrupt,
			terminate,
		})
	}

	async fn recv(&mut self) -> tg::Result<Outcome> {
		tokio::select! {
			signal = self.interrupt.recv() => {
				signal
					.map(|()| Outcome::Interrupt)
					.ok_or_else(|| tg::error!("the SIGINT signal stream ended"))
			},
			signal = self.terminate.recv() => {
				signal
					.map(|()| Outcome::Terminate)
					.ok_or_else(|| tg::error!("the SIGTERM signal stream ended"))
			},
		}
	}
}

impl TerminalSession {
	fn new(tty: std::fs::File, alternate_screen: bool) -> tg::Result<Self> {
		// Create the terminal.
		let backend = tui::backend::CrosstermBackend::new(TerminalFrame::new(true));
		let terminal = tui::Terminal::new(backend)
			.map_err(|error| tg::error!(!error, "failed to create the terminal backend"))?;
		let mut session = Self {
			alternate_screen: false,
			mouse_capture: false,
			raw_mode: false,
			terminal,
			tty,
		};

		// Enable raw mode.
		if !ct::terminal::is_raw_mode_enabled()
			.map_err(|error| tg::error!(!error, "failed to inspect raw mode"))?
		{
			ct::terminal::enable_raw_mode()
				.map_err(|error| tg::error!(!error, "failed to enable raw mode"))?;
			session.raw_mode = true;
		}

		// Enable mouse capture.
		session.mouse_capture = true;
		ct::queue!(
			session.terminal.backend_mut(),
			ct::event::EnableMouseCapture
		)
		.map_err(|error| tg::error!(!error, "failed to enable mouse capture"))?;

		// Enter the alternate screen.
		if alternate_screen {
			session.alternate_screen = true;
			ct::queue!(
				session.terminal.backend_mut(),
				ct::terminal::EnterAlternateScreen
			)
			.map_err(|error| tg::error!(!error, "failed to enter the alternate screen"))?;
		}

		Ok(session)
	}

	fn draw(&mut self, viewer: &mut Viewer) -> std::io::Result<()> {
		self.terminal
			.draw(|frame| viewer.render(frame.area(), frame.buffer_mut()))?;
		self.present()?;
		Ok(())
	}

	fn present(&mut self) -> std::io::Result<()> {
		self.terminal
			.backend_mut()
			.writer_mut()
			.write_to(&mut self.tty)?;
		Ok(())
	}
}

impl Drop for CursorGuard {
	fn drop(&mut self) {
		if let Some(tty) = self.0.as_mut() {
			ct::execute!(tty, ct::cursor::Show).ok();
		}
	}
}

impl Drop for TerminalSession {
	fn drop(&mut self) {
		if self.mouse_capture {
			ct::queue!(self.terminal.backend_mut(), ct::event::DisableMouseCapture).ok();
		}
		if self.alternate_screen {
			ct::queue!(
				self.terminal.backend_mut(),
				ct::terminal::LeaveAlternateScreen
			)
			.ok();
		}
		ct::queue!(self.terminal.backend_mut(), ct::cursor::Show).ok();
		self.present().ok();
		if self.raw_mode {
			ct::terminal::disable_raw_mode().ok();
		}
	}
}

fn yank(contents: &str) {
	if contents.is_empty() {
		return;
	}
	let Ok(mut tty) = std::fs::OpenOptions::new()
		.read(true)
		.write(true)
		.open("/dev/tty")
	else {
		return;
	};
	let encoded = data_encoding::BASE64.encode(contents.as_bytes());
	write!(tty, "\x1B]52;c;{encoded}\x07").ok();
}

fn render_inline_frame(writer: &mut impl std::io::Write, tree: &str) -> tg::Result<()> {
	let mut frame = TerminalFrame::new(true);

	// Clear the previous frame and let the terminal scroll as the tree grows.
	ct::queue!(
		frame,
		ct::cursor::Hide,
		ct::cursor::MoveToColumn(0),
		ct::terminal::Clear(ct::terminal::ClearType::FromCursorDown),
	)
	.map_err(|error| tg::error!(!error, "failed to write to the terminal"))?;
	let mut rows = 0;
	for (index, line) in tree.lines().enumerate() {
		let separator = if index == 0 { "" } else { "\r\n" };
		write!(frame, "{separator}{line}")
			.map_err(|error| tg::error!(!error, "failed to write to the terminal"))?;
		rows = index;
	}

	// Return to the first row of the frame, which may have scrolled up.
	if rows > 0 {
		ct::queue!(frame, ct::cursor::MoveUp(rows.to_u16().unwrap()))
			.map_err(|error| tg::error!(!error, "failed to write to the terminal"))?;
	}
	ct::queue!(frame, ct::cursor::MoveToColumn(0))
		.map_err(|error| tg::error!(!error, "failed to write to the terminal"))?;

	// Present the frame after restoring the cursor position.
	frame
		.write_to(writer)
		.map_err(|error| tg::error!(!error, "failed to write to the terminal"))?;

	Ok(())
}

fn render_block_and_get_area(title: &str, focused: bool, area: Rect, buffer: &mut Buffer) -> Rect {
	let style = if focused {
		Style::default().blue()
	} else {
		Style::default().dim()
	};
	let block = tui::widgets::Block::bordered()
		.border_type(tui::widgets::BorderType::Rounded)
		.title(format!(" {title} ").bold())
		.border_style(style);
	let inner = block.inner(area);
	block.render(area, buffer);
	inner
}

#[cfg(test)]
mod tests {
	use {
		super::{Item, Options, Pane, Viewer, render_inline_frame},
		crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers},
		ratatui::prelude::{Buffer, Rect},
		tangram_client::prelude::*,
	};

	#[tokio::test]
	async fn fullscreen_requests_follow_pane_visibility() {
		let local = tokio::task::LocalSet::new();
		let _guard = local.enter();
		let client = tg::Client::new(tg::Arg::default()).unwrap();
		let process = tg::Process::new(tg::process::Id::new(), tg::process::Options::default());
		let item = tg::Named::with_node(Item::Process(process));
		let (_sender, receiver) = tokio::sync::oneshot::channel();
		let mut viewer = Viewer::new(&client, item, receiver, Options::default()).unwrap();

		let area = Rect::new(0, 0, 80, 24);
		let mut buffer = Buffer::empty(area);

		let key = |c: char| {
			let modifiers = if c.is_uppercase() {
				KeyModifiers::SHIFT
			} else {
				KeyModifiers::NONE
			};
			Event::Key(KeyEvent::new(KeyCode::Char(c), modifiers))
		};

		// Open the log only when the pane becomes visible.
		viewer.handle(&key('3'));
		assert_eq!(viewer.panes.focus, Pane::Log);
		viewer.handle(&key('H'));
		viewer.render(area, &mut buffer);
		assert!(viewer.log.is_none());
		viewer.handle(&key('3'));
		viewer.handle(&key('3'));
		assert_eq!(viewer.panes.focus, Pane::Log);
		viewer.render(area, &mut buffer);
		assert!(viewer.log.is_some());

		assert!(viewer.data.is_some());
		viewer.handle(&key('2'));
		assert_eq!(viewer.panes.focus, Pane::Data);
		viewer.handle(&key('H'));
		viewer.render(area, &mut buffer);
		assert!(viewer.data.is_none());
		viewer.handle(&key('2'));
		viewer.handle(&key('2'));
		assert_eq!(viewer.panes.focus, Pane::Data);
		viewer.render(area, &mut buffer);
		assert!(viewer.data.is_some());

		// Toggle raw data only while the data pane has focus.
		let raw = viewer.data.as_ref().unwrap().display.settings.raw;
		viewer.handle(&key('1'));
		assert_eq!(viewer.panes.focus, Pane::Tree);
		viewer.handle(&key('r'));
		assert_eq!(viewer.data.as_ref().unwrap().display.settings.raw, raw);
		viewer.handle(&key('2'));
		viewer.handle(&key('r'));
		assert_ne!(viewer.data.as_ref().unwrap().display.settings.raw, raw);

		// Close the log when another pane fills the screen.
		viewer.panes.zoom();
		viewer.render(area, &mut buffer);
		assert!(viewer.log.is_none());
		viewer.panes.zoom();
		viewer.render(area, &mut buffer);
		assert!(viewer.log.is_some());
		viewer.show_help = true;
		viewer.render(area, &mut buffer);
		assert!(viewer.data.is_none());
		assert!(viewer.log.is_none());
	}

	#[test]
	fn inline_frames_grow_from_the_bottom_and_redraw_in_place() {
		let rows = std::num::NonZeroU16::new(4).unwrap();
		let columns = std::num::NonZeroU16::new(10).unwrap();
		let mut parser = vt100::Parser::new(rows, columns, 0);
		parser.process(b"\x1b[3;1Hprompt\r\n");

		for tree in ["root", "root\nchild\nleaf", "root\nnext"] {
			let mut bytes = Vec::new();
			render_inline_frame(&mut bytes, tree).unwrap();
			assert!(bytes.starts_with(b"\x1b[?2026h"));
			assert!(bytes.ends_with(b"\x1b[?2026l"));
			parser.process(&bytes);
		}

		let rows = parser.screen().rows(0, 10).collect::<Vec<_>>();
		assert_eq!(rows, ["prompt", "root", "next", ""]);
		assert_eq!(parser.screen().cursor_position(), (1, 0));
	}

	#[test]
	fn inline_frames_ignore_echoed_input() {
		// Create a terminal with the cursor on its bottom row.
		let rows = std::num::NonZeroU16::new(3).unwrap();
		let columns = std::num::NonZeroU16::new(10).unwrap();
		let mut parser = vt100::Parser::new(rows, columns, 0);
		parser.process(b"\x1b[3;1H");

		// Render frames before and after an echoed arrow key shifts the cursor.
		let tree = "building";
		for frame in 0..3 {
			if frame == 1 {
				parser.process(b"^[[A");
			}
			let mut bytes = Vec::new();
			render_inline_frame(&mut bytes, tree).unwrap();
			parser.process(&bytes);
		}

		// Assert that only the bottom row contains the tree and the cursor is restored.
		let rows = parser.screen().rows(0, 10).collect::<Vec<_>>();
		assert_eq!(rows, ["", "", tree]);
		assert_eq!(parser.screen().cursor_position(), (2, 0));
	}
}
