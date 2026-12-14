use {
	crossterm::event::{MouseButton, MouseEvent, MouseEventKind},
	num::ToPrimitive as _,
	ratatui::layout::{Direction, Position, Rect},
	tangram_cli_core::config::{BoolOr, ViewerLayout},
};

const ORDER: [Pane; 3] = [Pane::Tree, Pane::Data, Pane::Log];

pub(super) struct Panes {
	areas: [Rect; 3],
	dividers: [Option<Divider>; 2],
	drag: Option<usize>,
	pub focus: Pane,
	hidden: [bool; 3],
	ratios: [f64; 2],
	rotated: bool,
	pub zoomed: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Pane {
	Data,
	Log,
	Tree,
}

#[derive(Clone, Copy)]
struct Divider {
	area: Rect,
	direction: Direction,
	position: u16,
}

impl Panes {
	pub fn new(layout: ViewerLayout) -> Self {
		let size = |pane, default| match pane {
			BoolOr::Bool(visible) => (!visible, default),
			BoolOr::Value(size) => (false, size),
		};
		let (hide_tree, tree) = size(layout.tree, 1.0 / 3.0);
		let (hide_data, data) = size(layout.data, 0.5);
		Self {
			areas: [Rect::default(); 3],
			dividers: [None; 2],
			drag: None,
			focus: Pane::Tree,
			hidden: [hide_data, !layout.log, hide_tree],
			ratios: [tree, data],
			rotated: layout.rotated,
			zoomed: false,
		}
	}

	pub fn settings(&self) -> ViewerLayout {
		let size = |pane: Pane, ratio| {
			if self.hidden[pane as usize] {
				BoolOr::Bool(false)
			} else {
				BoolOr::Value(ratio)
			}
		};
		ViewerLayout {
			data: size(Pane::Data, self.ratios[1]),
			log: !self.hidden[Pane::Log as usize],
			rotated: self.rotated,
			tree: size(Pane::Tree, self.ratios[0]),
		}
	}

	pub fn layout(&mut self, area: Rect, process: bool) {
		self.dividers = [None; 2];
		self.areas = [Rect::default(); 3];
		// Temporarily show the tree when a log-only layout has no process.
		if !ORDER.iter().any(|&pane| self.visible(pane, process)) {
			self.focus = Pane::Tree;
			self.areas[Pane::Tree as usize] = area;
			return;
		}
		if !self.visible(self.focus, process) {
			self.cycle(false, process);
		}
		if self.zoomed {
			self.areas[self.focus as usize] = area;
			return;
		}

		let horizontal = (area.width >= 72) != self.rotated;
		let (primary, secondary) = if horizontal {
			(Direction::Horizontal, Direction::Vertical)
		} else {
			(Direction::Vertical, Direction::Horizontal)
		};
		let tree = self.visible(Pane::Tree, process);
		let data = self.visible(Pane::Data, process);
		let log = self.visible(Pane::Log, process);
		let rest = if tree && (data || log) {
			let (first, rest) = self.split(0, area, primary);
			self.areas[Pane::Tree as usize] = first;
			rest
		} else {
			area
		};
		match (data, log) {
			(true, true) => {
				let (first, second) = self.split(1, rest, secondary);
				self.areas[Pane::Data as usize] = first;
				self.areas[Pane::Log as usize] = second;
			},
			(true, false) => self.areas[Pane::Data as usize] = rest,
			(false, true) => self.areas[Pane::Log as usize] = rest,
			(false, false) => self.areas[Pane::Tree as usize] = area,
		}
	}

	fn split(&mut self, index: usize, area: Rect, direction: Direction) -> (Rect, Rect) {
		let mut divider = Divider {
			area,
			direction,
			position: 0,
		};
		let length = divider.length();
		let minimum = (length / 2).min(match direction {
			Direction::Horizontal => 12,
			Direction::Vertical => 4,
		});
		let position = (f64::from(length) * self.ratios[index])
			.round()
			.to_u16()
			.unwrap()
			.clamp(minimum, length - minimum);
		divider.position = position;
		self.dividers[index] = Some(divider);
		let mut first = area;
		let mut second = area;
		match direction {
			Direction::Horizontal => {
				first.width = position;
				second.x += position;
				second.width -= position;
			},
			Direction::Vertical => {
				first.height = position;
				second.y += position;
				second.height -= position;
			},
		}
		(first, second)
	}

	fn visible(&self, pane: Pane, process: bool) -> bool {
		!self.hidden[pane as usize] && (pane != Pane::Log || process)
	}

	pub fn area(&self, pane: Pane) -> Option<Rect> {
		let area = self.areas[pane as usize];
		(!area.is_empty()).then_some(area)
	}

	pub fn show_tree(&mut self) {
		self.hidden[Pane::Tree as usize] = false;
		self.focus = Pane::Tree;
	}

	pub fn toggle(&mut self, pane: Pane, process: bool) {
		self.drag = None;
		if pane == Pane::Log && !process {
			return;
		}
		if !ORDER.iter().any(|&pane| self.visible(pane, process)) {
			self.show_tree();
		}
		let visible = self.visible(pane, process);
		if visible
			&& !ORDER
				.iter()
				.any(|&other| other != pane && self.visible(other, process))
		{
			return;
		}
		self.zoomed = false;
		self.hidden[pane as usize] = visible;
		if self.focus == pane && visible {
			self.cycle(false, process);
		}
	}

	pub fn cycle(&mut self, backwards: bool, process: bool) {
		let index = ORDER.iter().position(|pane| *pane == self.focus).unwrap();
		for offset in 1..=ORDER.len() {
			let index = if backwards {
				index + ORDER.len() - offset
			} else {
				index + offset
			};
			let pane = ORDER[index % ORDER.len()];
			if self.visible(pane, process) {
				self.focus = pane;
				return;
			}
		}
	}

	pub fn rotate(&mut self) {
		self.drag = None;
		self.rotated = !self.rotated;
		self.zoomed = false;
	}

	pub fn zoom(&mut self) {
		self.drag = None;
		self.zoomed = !self.zoomed;
	}

	pub fn mouse(&mut self, event: MouseEvent) -> Option<Pane> {
		let point = Position::new(event.column, event.row);
		let pane = ORDER
			.into_iter()
			.find(|&pane| self.areas[pane as usize].contains(point));
		match event.kind {
			MouseEventKind::Down(MouseButton::Left) => {
				self.drag = self
					.dividers
					.iter()
					.position(|divider| divider.is_some_and(|divider| divider.hit(point)));
				if self.drag.is_none()
					&& let Some(pane) = pane
				{
					self.focus = pane;
					return Some(pane);
				}
			},
			MouseEventKind::Drag(MouseButton::Left) => {
				if let Some(index) = self.drag
					&& let Some(divider) = self.dividers[index]
				{
					let length = divider.length().max(1);
					let position = divider.offset(point).min(length);
					self.ratios[index] = f64::from(position) / f64::from(length);
				}
			},
			MouseEventKind::Up(MouseButton::Left) => self.drag = None,
			_ => return pane,
		}
		None
	}
}

impl Divider {
	fn length(self) -> u16 {
		match self.direction {
			Direction::Horizontal => self.area.width,
			Direction::Vertical => self.area.height,
		}
	}

	fn offset(self, point: Position) -> u16 {
		match self.direction {
			Direction::Horizontal => point.x.saturating_sub(self.area.x),
			Direction::Vertical => point.y.saturating_sub(self.area.y),
		}
	}

	fn hit(self, point: Position) -> bool {
		let offset = self.offset(point);
		self.area.contains(point)
			&& (offset == self.position || offset.saturating_add(1) == self.position)
	}
}

#[cfg(test)]
mod tests {
	use {
		super::{BoolOr, Pane, Panes, ViewerLayout},
		crossterm::event::{KeyModifiers, MouseButton, MouseEvent, MouseEventKind},
		ratatui::layout::Rect,
	};

	fn mouse(kind: MouseEventKind, column: u16, row: u16) -> MouseEvent {
		MouseEvent {
			column,
			kind,
			modifiers: KeyModifiers::NONE,
			row,
		}
	}

	#[test]
	fn drags_both_dividers_and_preserves_proportions() {
		let mut panes = Panes::new(ViewerLayout::default());
		let area = Rect::new(0, 0, 120, 40);
		panes.layout(area, true);
		for (column, row, x, y) in [(39, 8, 60, 8), (80, 20, 80, 30)] {
			panes.mouse(mouse(MouseEventKind::Down(MouseButton::Left), column, row));
			panes.mouse(mouse(MouseEventKind::Drag(MouseButton::Left), x, y));
			panes.mouse(mouse(MouseEventKind::Up(MouseButton::Left), x, y));
			panes.layout(area, true);
		}
		assert_eq!(panes.area(Pane::Data), Some(Rect::new(60, 0, 60, 30)));
		let settings = panes.settings();
		assert_eq!(
			settings,
			ViewerLayout {
				data: BoolOr::Value(0.75),
				tree: BoolOr::Value(0.5),
				..ViewerLayout::default()
			}
		);
		let mut panes = Panes::new(settings);
		panes.layout(Rect::new(0, 0, 100, 32), true);
		assert_eq!(panes.area(Pane::Log), Some(Rect::new(50, 24, 50, 8)));
		panes.rotate();
		panes.layout(area, true);
		assert_eq!(panes.area(Pane::Data), Some(Rect::new(0, 20, 90, 20)));
	}

	#[test]
	fn hidden_panes_save_as_false_and_keep_their_session_size() {
		let layout = ViewerLayout {
			tree: BoolOr::Value(0.4),
			..ViewerLayout::default()
		};
		let mut panes = Panes::new(layout);
		panes.toggle(Pane::Tree, true);
		let saved = panes.settings();
		assert_eq!(saved.tree, BoolOr::Bool(false));
		panes.toggle(Pane::Tree, true);
		assert_eq!(panes.settings().tree, layout.tree);
		let mut restored = Panes::new(saved);
		restored.toggle(Pane::Tree, true);
		assert_eq!(restored.settings().tree, BoolOr::Value(1.0 / 3.0));
	}

	#[test]
	fn skips_hidden_panes_and_keeps_a_visible_pane() {
		let mut panes = Panes::new(ViewerLayout::default());
		let area = Rect::new(0, 0, 120, 40);
		panes.toggle(Pane::Data, true);
		panes.cycle(false, true);
		assert_eq!(panes.focus, Pane::Log);
		panes.toggle(Pane::Tree, true);
		panes.toggle(Pane::Log, true);
		panes.layout(area, true);
		assert_eq!(panes.area(Pane::Log), Some(area));
		let settings = panes.settings();
		panes.layout(area, false);
		assert_eq!(panes.settings(), settings);
		assert_eq!(panes.area(Pane::Tree), Some(area));
		assert_eq!(panes.focus, Pane::Tree);
		panes.toggle(Pane::Data, false);
		panes.layout(area, false);
		assert!(panes.area(Pane::Data).is_some());
	}

	#[test]
	fn zoom_follows_focus_and_restores_the_layout() {
		let mut panes = Panes::new(ViewerLayout::default());
		let area = Rect::new(0, 0, 120, 40);
		panes.toggle(Pane::Log, true);
		panes.ratios[0] = 0.6;
		panes.layout(area, true);
		let original = panes.areas;

		panes.zoom();
		panes.layout(area, true);
		assert_eq!(panes.area(Pane::Tree), Some(area));
		assert_eq!(panes.area(Pane::Data), None);
		assert!(panes.dividers.iter().all(Option::is_none));
		panes.cycle(true, true);
		panes.layout(area, true);
		assert_eq!(panes.area(Pane::Data), Some(area));

		panes.zoom();
		panes.layout(area, true);
		assert_eq!(panes.areas, original);
		assert_eq!(panes.focus, Pane::Data);
	}
}
