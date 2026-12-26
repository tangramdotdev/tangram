use {
	crate::prelude::*,
	serde_with::{DisplayFromStr, PickFirst, serde_as},
	std::cmp::Ordering,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
	tangram_uri::Uri,
	tangram_util::serde::{is_default, is_false, is_true, return_true},
};

#[serde_as]
#[derive(
	Clone,
	Debug,
	Eq,
	Hash,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
pub struct Arg {
	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub cached: bool,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cursor: Option<String>,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default = return_true(), skip_serializing_if = is_true)]
	#[serde(default = "return_true", skip_serializing_if = "is_true")]
	pub groups: bool,

	#[deser(as = Option<deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>>)]
	#[serde_as(as = "Option<PickFirst<(_, DisplayFromStr)>>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub limit: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::location::Arg>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub node: Option<tg::Id>,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default = return_true(), skip_serializing_if = is_true)]
	#[serde(default = "return_true", skip_serializing_if = "is_true")]
	pub organizations: bool,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub recursive: bool,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub reverse: bool,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default = return_true(), skip_serializing_if = is_true)]
	#[serde(default = "return_true", skip_serializing_if = "is_true")]
	pub secrets: bool,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default = return_true(), skip_serializing_if = is_true)]
	#[serde(default = "return_true", skip_serializing_if = "is_true")]
	pub tags: bool,

	#[deser(alias = "ttl", default, skip_serializing_if = is_default)]
	#[serde(alias = "ttl", default, skip_serializing_if = "is_default")]
	pub time_to_live: tg::remote::cache::TimeToLive,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default = return_true(), skip_serializing_if = is_true)]
	#[serde(default = "return_true", skip_serializing_if = "is_true")]
	pub users: bool,
}

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
pub struct Output {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cursor: Option<String>,

	pub items: Vec<Item>,
}

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
pub struct Item {
	pub id: tg::Id,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::Location>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub parent: Option<tg::Id>,

	pub specifier: tg::Specifier,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub target: Option<tg::Either<tg::object::Id, tg::process::Id>>,
}

impl Default for Arg {
	fn default() -> Self {
		Self {
			cached: false,
			cursor: None,
			groups: true,
			limit: None,
			location: None,
			node: None,
			organizations: true,
			recursive: false,
			reverse: false,
			secrets: true,
			tags: true,
			time_to_live: tg::remote::cache::TimeToLive::default(),
			users: true,
		}
	}
}

impl Item {
	#[must_use]
	pub fn id(&self) -> &tg::Id {
		&self.id
	}

	#[must_use]
	pub fn kind(&self) -> tg::id::Kind {
		self.id.kind()
	}

	#[must_use]
	pub fn location(&self) -> Option<&tg::Location> {
		self.location.as_ref()
	}

	#[must_use]
	pub fn name(&self) -> &str {
		self.specifier.name()
	}

	#[must_use]
	pub fn parent(&self) -> Option<&tg::Id> {
		self.parent.as_ref()
	}

	#[must_use]
	pub fn specifier(&self) -> &tg::Specifier {
		&self.specifier
	}

	#[must_use]
	pub fn target(&self) -> Option<&tg::Either<tg::object::Id, tg::process::Id>> {
		self.target.as_ref()
	}
}

impl tg::Session {
	pub async fn list(&self, mut arg: tg::list::Arg) -> tg::Result<tg::list::Output> {
		let method = http::Method::GET;
		let path = arg
			.node
			.take()
			.map_or_else(|| "/list".to_owned(), |node| format!("/list/{node}"));
		let uri = Uri::builder().path_raw(&path).build().unwrap();
		let request = http::request::Builder::default()
			.method(method)
			.uri(uri)
			.header(http::header::ACCEPT, mime::APPLICATION_JSON.to_string())
			.arg(&arg, tangram_http::body::Empty::new())
			.map_err(|error| tg::error!(!error, "failed to serialize the arg"))?
			.unwrap();
		let response = self
			.send_with_retry(request)
			.await
			.map_err(|error| tg::error!(!error, "failed to send the request"))?;
		if !response.status().is_success() {
			let status = response.status();
			let error = response
				.json::<tg::Error>()
				.await
				.map_err(|error| tg::error!(!error, "failed to deserialize the error response"))?;
			let error = tg::error!(!error, status = %status, "the request failed");
			return Err(error);
		}
		let output = response
			.json()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the response"))?;
		Ok(output)
	}
}

#[must_use]
pub(crate) fn matches(t: &str, p: &str) -> bool {
	for p in p.split(',') {
		if p == "*" {
		} else if let Some(p) = p.strip_prefix("^") {
			let order = compare(t, p);
			if !matches!(order, Ordering::Greater | Ordering::Equal) {
				return false;
			}
			let next = next(p);
			let order = compare(t, &next);
			if !matches!(order, Ordering::Less) {
				return false;
			}
		} else if let Some(p) = p.strip_prefix(">=") {
			let order = compare(t, p);
			if !matches!(order, Ordering::Greater | Ordering::Equal) {
				return false;
			}
		} else if let Some(p) = p.strip_prefix('>') {
			let order = compare(t, p);
			if !matches!(order, Ordering::Greater) {
				return false;
			}
		} else if let Some(p) = p.strip_prefix("<=") {
			let order = compare(t, p);
			if !matches!(order, Ordering::Less | Ordering::Equal) {
				return false;
			}
		} else if let Some(p) = p.strip_prefix('<') {
			let order = compare(t, p);
			if !matches!(order, Ordering::Less) {
				return false;
			}
		} else if let Some(p) = p.strip_prefix('=') {
			let order = compare(t, p);
			if !matches!(order, Ordering::Equal) {
				return false;
			}
		} else if t != p {
			return false;
		}
	}
	true
}

fn next(p: &str) -> String {
	let mut chars = p.chars().peekable();
	let mut output = String::new();
	while chars.peek().is_some_and(|c| !c.is_alphanumeric()) {
		output.push(chars.next().unwrap());
	}
	if chars.peek().is_some_and(char::is_ascii_digit) {
		let mut s = String::new();
		while chars.peek().is_some_and(char::is_ascii_digit) {
			s.push(chars.next().unwrap());
		}
		let n = s.parse::<u64>().unwrap();
		let s = (n + 1).to_string();
		output.push_str(&s);
	} else {
		while chars.peek().is_some_and(char::is_ascii_alphabetic) {
			output.push(chars.next().unwrap());
		}
		output.push('0');
	}
	output.extend(chars);
	output
}

pub fn compare(a: &str, b: &str) -> Ordering {
	let mut a_chars = a.chars().peekable();
	let mut b_chars = b.chars().peekable();
	loop {
		while a_chars
			.peek()
			.is_some_and(|c| !c.is_alphanumeric() && *c != '~')
		{
			a_chars.next();
		}
		while b_chars
			.peek()
			.is_some_and(|c| !c.is_alphanumeric() && *c != '~')
		{
			b_chars.next();
		}
		let a_is_tilde = a_chars.peek() == Some(&'~');
		let b_is_tilde = b_chars.peek() == Some(&'~');
		if a_is_tilde && b_is_tilde {
			a_chars.next();
			b_chars.next();
			continue;
		}
		if a_is_tilde {
			return Ordering::Less;
		}
		if b_is_tilde {
			return Ordering::Greater;
		}
		if a_chars.peek().is_none() && b_chars.peek().is_none() {
			return Ordering::Equal;
		}
		if a_chars.peek().is_none() {
			return Ordering::Less;
		}
		if b_chars.peek().is_none() {
			return Ordering::Greater;
		}
		let a_is_digit = a_chars.peek().unwrap().is_ascii_digit();
		let b_is_digit = b_chars.peek().unwrap().is_ascii_digit();
		match (a_is_digit, b_is_digit) {
			(true, false) => return Ordering::Greater,
			(false, true) => return Ordering::Less,
			_ => {},
		}
		if a_is_digit {
			let mut a_num_str = String::new();
			while a_chars.peek().is_some_and(char::is_ascii_digit) {
				a_num_str.push(a_chars.next().unwrap());
			}
			let mut b_num_str = String::new();
			while b_chars.peek().is_some_and(char::is_ascii_digit) {
				b_num_str.push(b_chars.next().unwrap());
			}
			let a_num: u64 = a_num_str.parse().unwrap_or(0);
			let b_num: u64 = b_num_str.parse().unwrap_or(0);
			match a_num.cmp(&b_num) {
				Ordering::Equal => {},
				other => return other,
			}
		} else {
			let mut a_alpha = String::new();
			while a_chars.peek().is_some_and(char::is_ascii_alphabetic) {
				a_alpha.push(a_chars.next().unwrap());
			}
			let mut b_alpha = String::new();
			while b_chars.peek().is_some_and(char::is_ascii_alphabetic) {
				b_alpha.push(b_chars.next().unwrap());
			}
			match a_alpha.cmp(&b_alpha) {
				Ordering::Equal => {},
				other => return other,
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	// Numeric segments compare by value, ignoring leading zeros.
	#[test]
	fn test_compare_numeric_leading_zeros() {
		assert_eq!(compare("1.0010", "1.10"), Ordering::Equal);
		assert_eq!(compare("1.05", "1.5"), Ordering::Equal);
		assert_eq!(compare("010", "10"), Ordering::Equal);
		assert_eq!(compare("000", "0"), Ordering::Equal);
	}

	// Numeric segments are ordered by their integer value rather than lexically.
	#[test]
	fn test_compare_numeric_segments() {
		assert_eq!(compare("1.0010", "1.9"), Ordering::Greater);
		assert_eq!(compare("2.50", "2.5"), Ordering::Greater);
		assert_eq!(compare("10", "2"), Ordering::Greater);
		assert_eq!(compare("1.2", "1.10"), Ordering::Less);
	}

	// A version with additional segments is ordered after a shorter prefix of it.
	#[test]
	fn test_compare_length_differs() {
		assert_eq!(compare("1.0", "1"), Ordering::Greater);
		assert_eq!(compare("1", "1.0"), Ordering::Less);
		assert_eq!(compare("1.2.3", "1.2"), Ordering::Greater);
		assert_eq!(compare("1.2", "1.2.3"), Ordering::Less);
	}

	// Non-alphanumeric separator characters are ignored when comparing versions.
	#[test]
	fn test_compare_separators_ignored() {
		assert_eq!(compare("fc4", "fc.4"), Ordering::Equal);
		assert_eq!(compare("2xFg33.+f.5", "2xFg33f5"), Ordering::Equal);
		assert_eq!(compare("1-2-3", "1.2.3"), Ordering::Equal);
		assert_eq!(compare("a_b_c", "a.b.c"), Ordering::Equal);
	}

	// A numeric segment is ordered after an alphabetic segment at the same position.
	#[test]
	fn test_compare_numeric_vs_alphabetic() {
		assert_eq!(compare("2a", "2.0"), Ordering::Less);
		assert_eq!(compare("2.0", "2a"), Ordering::Greater);
		assert_eq!(compare("1.0", "1.fc4"), Ordering::Greater);
		assert_eq!(compare("1.fc4", "1.0"), Ordering::Less);
		assert_eq!(compare("0", "Z"), Ordering::Greater);
	}

	// Alphabetic segments are compared case-sensitively, so uppercase sorts before lowercase.
	#[test]
	fn test_compare_alphabetic_case_sensitive() {
		assert_eq!(compare("FC5", "fc4"), Ordering::Less);
		assert_eq!(compare("fc4", "FC5"), Ordering::Greater);
		assert_eq!(compare("add", "ZULU"), Ordering::Greater);
		assert_eq!(compare("ZULU", "add"), Ordering::Less);
	}

	// Alphabetic segments are ordered lexicographically.
	#[test]
	fn test_compare_alphabetic_lexicographic() {
		assert_eq!(compare("b", "a"), Ordering::Greater);
		assert_eq!(compare("a", "b"), Ordering::Less);
		assert_eq!(compare("abc", "abd"), Ordering::Less);
		assert_eq!(compare("xyz", "abc"), Ordering::Greater);
	}

	// Identical version strings, including empty strings, compare as equal.
	#[test]
	fn test_compare_equal() {
		assert_eq!(compare("1.0", "1.0"), Ordering::Equal);
		assert_eq!(compare("abc", "abc"), Ordering::Equal);
		assert_eq!(compare("1.2.3", "1.2.3"), Ordering::Equal);
		assert_eq!(compare("", ""), Ordering::Equal);
	}

	// An empty string is ordered before any non-empty string.
	#[test]
	fn test_compare_empty_strings() {
		assert_eq!(compare("", "1"), Ordering::Less);
		assert_eq!(compare("1", ""), Ordering::Greater);
		assert_eq!(compare("", "a"), Ordering::Less);
		assert_eq!(compare("a", ""), Ordering::Greater);
	}

	// Versions mixing numeric, alphabetic, and tilde segments compare correctly.
	#[test]
	fn test_compare_complex_mixed() {
		assert_eq!(compare("1.2alpha3", "1.2alpha4"), Ordering::Less);
		assert_eq!(compare("1.2alpha4", "1.2alpha3"), Ordering::Greater);
		assert_eq!(compare("1.2.3alpha", "1.2.3beta"), Ordering::Less);
		assert_eq!(compare("1.2.3~rc1", "1.2.3"), Ordering::Less);
	}

	// A tilde segment sorts before everything else, including the absence of a segment.
	#[test]
	fn test_compare_tilde() {
		assert_eq!(compare("1.0~rc1", "1.0"), Ordering::Less);
		assert_eq!(compare("1.0", "1.0~rc1"), Ordering::Greater);
		assert_eq!(compare("1.0~alpha", "1.0~beta"), Ordering::Less);
		assert_eq!(compare("1.0~~", "1.0~"), Ordering::Less);
		assert_eq!(compare("1.0~", "1.0"), Ordering::Less);
	}

	// Runs of arbitrary separator characters are all ignored when comparing versions.
	#[test]
	fn test_compare_all_separators() {
		assert_eq!(compare("1...2", "1.2"), Ordering::Equal);
		assert_eq!(compare("1---2", "1.2"), Ordering::Equal);
		assert_eq!(compare("1@#$%2", "1.2"), Ordering::Equal);
	}

	// The comparison produces the expected ordering for realistic semantic version strings.
	#[test]
	fn test_compare_realistic_versions() {
		assert_eq!(compare("1.0.0", "0.9.9"), Ordering::Greater);
		assert_eq!(compare("2.1.0", "2.0.99"), Ordering::Greater);
		assert_eq!(compare("1.0.0-alpha", "1.0.0-beta"), Ordering::Less);
		assert_eq!(compare("1.0.0-rc1", "1.0.0-rc2"), Ordering::Less);
		assert_eq!(compare("3.14.159", "3.14.16"), Ordering::Greater);
	}

	// The wildcard pattern matches any version string.
	#[test]
	fn test_matches_star() {
		assert!(matches("1.0.0", "*"));
		assert!(matches("anything", "*"));
		assert!(matches("", "*"));
	}

	// A bare version pattern matches only an identical version.
	#[test]
	fn test_matches_exact() {
		assert!(matches("1.0.0", "1.0.0"));
		assert!(matches("1.2.3", "1.2.3"));
		assert!(!matches("1.0.0", "1.0.1"));
		assert!(!matches("1.2.3", "1.2.4"));
	}

	// The greater-than operator matches only versions strictly above the bound.
	#[test]
	fn test_matches_greater_than() {
		assert!(matches("2.0.0", ">1.0.0"));
		assert!(matches("1.5", ">1.0"));
		assert!(!matches("1.0.0", ">1.0.0"));
		assert!(!matches("0.9", ">1.0"));
	}

	// The greater-than-or-equal operator matches versions at or above the bound.
	#[test]
	fn test_matches_greater_than_or_equal() {
		assert!(matches("2.0.0", ">=1.0.0"));
		assert!(matches("1.0.0", ">=1.0.0"));
		assert!(matches("1.5", ">=1.0"));
		assert!(!matches("0.9", ">=1.0"));
	}

	// The less-than operator matches only versions strictly below the bound.
	#[test]
	fn test_matches_less_than() {
		assert!(matches("0.9", "<1.0"));
		assert!(matches("1.0~rc1", "<1.0"));
		assert!(!matches("1.0", "<1.0"));
		assert!(!matches("2.0", "<1.0"));
	}

	// The less-than-or-equal operator matches versions at or below the bound.
	#[test]
	fn test_matches_less_than_or_equal() {
		assert!(matches("0.9", "<=1.0"));
		assert!(matches("1.0", "<=1.0"));
		assert!(matches("1.0~rc1", "<=1.0"));
		assert!(!matches("1.1", "<=1.0"));
	}

	// The explicit equality operator matches only an identical version.
	#[test]
	fn test_matches_equal_operator() {
		assert!(matches("1.0.0", "=1.0.0"));
		assert!(matches("1.2.3", "=1.2.3"));
		assert!(!matches("1.0.1", "=1.0.0"));
	}

	// The caret operator matches versions from the bound up to the next major version.
	#[test]
	fn test_matches_caret() {
		assert!(matches("1.2.3", "^1.2.3"));
		assert!(matches("1.2.4", "^1.2.3"));
		assert!(matches("1.99.99", "^1.2.3"));
		assert!(matches("2.0.0", "^1.2.3"));
		assert!(matches("2.2.2", "^1.2.3"));
		assert!(!matches("2.2.3", "^1.2.3"));
		assert!(!matches("2.3.0", "^1.2.3"));
		assert!(!matches("1.2.2", "^1.2.3"));
		assert!(!matches("3.0.0", "^1.2.3"));
	}

	// A comma-separated pattern matches only versions satisfying every constraint.
	#[test]
	fn test_matches_multiple_constraints() {
		assert!(matches("1.5", ">=1.0,<2.0"));
		assert!(matches("1.0", ">=1.0,<2.0"));
		assert!(matches("1.99", ">=1.0,<2.0"));
		assert!(!matches("0.9", ">=1.0,<2.0"));
		assert!(!matches("2.0", ">=1.0,<2.0"));
		assert!(!matches("2.1", ">=1.0,<2.0"));
	}

	// Range matching treats tilde prerelease versions as ordered before their release.
	#[test]
	fn test_matches_with_tilde() {
		assert!(matches("1.0~rc1", "<1.0"));
		assert!(matches("1.0~rc2", ">1.0~rc1"));
		assert!(matches("1.0~beta", ">=1.0~alpha"));
		assert!(!matches("1.0", "<1.0~rc1"));
	}

	// Combined lower- and upper-bound range patterns match versions within the range.
	#[test]
	fn test_matches_complex_patterns() {
		assert!(matches("1.2.5", ">=1.2.0,<1.3.0"));
		assert!(matches("2.0.0", ">1.0.0,<3.0.0"));
		assert!(matches("1.5.10", ">=1.5.0,<=1.5.10"));
		assert!(!matches("1.5.11", ">=1.5.0,<=1.5.10"));
	}
}
