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
	use {super::Filter, crate::prelude::*, deser_value::value};

	#[test]
	fn runner_owner() {
		for (owner, expected) in [
			(None, value!({})),
			(Some(Filter::Any), value!({"owner": {"kind": "any"}})),
			(
				Some(Filter::Exact("any".parse().unwrap())),
				value!({"owner": "any"}),
			),
		] {
			let arg = tg::runner::list::Arg {
				owner,
				..Default::default()
			};
			assert_eq!(deser_value::to_value(&arg).unwrap(), expected);
			let decoded: tg::runner::list::Arg = deser_value::from_value(&expected).unwrap();
			assert_eq!(decoded.owner, arg.owner);
		}
	}
}
