use {deser_value::Value, tangram_client::prelude::*};

pub(crate) fn json_encode(mut value: Value) -> tg::Result<String> {
	sort_keys(&mut value);
	deser_json::to_string(&value).map_err(|error| tg::error!(!error, "failed to encode the value"))
}

// Keep JSON object keys sorted at every level.
fn sort_keys(value: &mut Value) {
	if let Some(map) = value.as_map_mut() {
		map.sort_by(|a, _, b, _| a.as_str().cmp(&b.as_str()));
		for value in map.values_mut() {
			sort_keys(value);
		}
	} else if let Some(items) = value.as_seq_mut() {
		for value in items {
			sort_keys(value);
		}
	}
}
