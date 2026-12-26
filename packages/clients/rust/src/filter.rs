/// An explicit list filter. Omit the filter to use the operation's default.
#[derive(Clone, Copy, Debug, Eq, PartialEq, deser::Deserialize, deser::Serialize)]
#[deser(rename_all = "snake_case", tag = "kind")]
pub enum Filter<T> {
	Any,

	#[deser(untagged)]
	Exact(T),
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
			assert_eq!(tangram_util::json::to_value(&arg).unwrap(), expected);
			let decoded: tg::runner::list::Arg = tangram_util::json::from_value(expected).unwrap();
			assert_eq!(decoded.owner, arg.owner);
		}
	}
}
