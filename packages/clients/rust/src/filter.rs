/// An explicit list filter. Omit the filter to use the operation's default.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum Filter<T> {
	Any,

	#[serde(untagged)]
	Exact(T),
}

impl<'de, T: serde::Deserialize<'de>> serde::Deserialize<'de> for Filter<T> {
	fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
		#[derive(serde::Deserialize)]
		#[serde(
			remote = "Filter",
			deny_unknown_fields,
			rename_all = "snake_case",
			tag = "kind"
		)]
		enum FilterArg<T> {
			Any {},

			#[serde(untagged)]
			Exact(T),
		}

		FilterArg::deserialize(deserializer)
	}
}

#[cfg(test)]
mod tests {
	use {super::Filter, crate::prelude::*, serde_json::json};

	#[test]
	fn runner_owner() {
		for (owner, expected) in [
			(None, json!({})),
			(Some(Filter::Any), json!({"owner": {"kind": "any"}})),
			(
				Some(Filter::Exact("any".parse().unwrap())),
				json!({"owner": "any"}),
			),
		] {
			let arg = tg::runner::list::Arg {
				owner,
				..Default::default()
			};
			assert_eq!(serde_json::to_value(&arg).unwrap(), expected);
			let decoded: tg::runner::list::Arg = serde_json::from_value(expected).unwrap();
			assert_eq!(decoded.owner, arg.owner);
		}
	}
}
