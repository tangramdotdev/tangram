use {pyo3::prelude::*, tangram_client as tg};

#[pyclass]
struct Interrupt {
	guard: Option<tangram_util::interrupt::Guard>,
}

#[pymethods]
impl Interrupt {
	#[new]
	fn new() -> std::io::Result<Self> {
		let guard = tangram_util::interrupt::Guard::new()?;
		Ok(Self { guard })
	}

	fn close(&mut self) {
		self.guard.take();
	}
}

#[pyfunction]
fn blob_chunk_lengths(bytes: &[u8]) -> Vec<usize> {
	tg::blob::chunks(bytes)
		.into_iter()
		.map(|range| range.len())
		.collect()
}

#[pyfunction]
fn checksum(input: &[u8], algorithm: &str) -> PyResult<String> {
	let algorithm = algorithm
		.parse()
		.map_err(|error| to_python_error(&tg::error!(!error, "invalid checksum algorithm")))?;
	let mut writer = tg::checksum::Writer::new(algorithm);
	writer.update(input);
	let output = writer.finalize().to_string();
	Ok(output)
}

#[pyfunction]
fn graph_leaf_counts(input: &str) -> PyResult<Vec<usize>> {
	let leaf = deser_json::from_str::<tg::graph::data::Leaf>(input).map_err(|error| {
		to_python_error(&tg::error!(!error, "failed to deserialize the graph leaf"))
	})?;
	let leaf = leaf
		.without_location()
		.map_err(|error| to_python_error(&error))?;
	let counts = tg::graph::data::Leaf::counts(&leaf.nodes);
	Ok(counts)
}

#[pyfunction]
fn normalize_object(input: &str) -> PyResult<String> {
	let data = deser_json::from_str::<tg::object::Data>(input).map_err(|error| {
		to_python_error(&tg::error!(!error, "failed to deserialize the object data"))
	})?;
	let data = data
		.without_location()
		.map_err(|error| to_python_error(&error))?;
	let output = deser_json::to_string(&data).map_err(|error| {
		to_python_error(&tg::error!(!error, "failed to serialize the object data"))
	})?;
	Ok(output)
}

#[pyfunction]
fn object_id(input: &str) -> PyResult<String> {
	let data = deser_json::from_str::<tg::object::Data>(input).map_err(|error| {
		to_python_error(&tg::error!(!error, "failed to deserialize the object data"))
	})?;
	let data = data
		.without_location()
		.map_err(|error| to_python_error(&error))?;
	let bytes = data.serialize().map_err(|error| to_python_error(&error))?;
	data.check_limits(bytes.len())
		.map_err(|error| to_python_error(&error))?;
	let id = tg::object::Id::new(data.kind(), &bytes);
	Ok(id.to_string())
}

#[pyfunction]
fn parse_value(input: &str) -> PyResult<String> {
	let value = input
		.parse::<tg::Value>()
		.map_err(|error| to_python_error(&error))?;
	let output = deser_json::to_string(&value.to_data()).map_err(|error| {
		to_python_error(&tg::error!(!error, "failed to serialize the value data"))
	})?;
	Ok(output)
}

#[pyfunction]
fn stringify_value(input: &str) -> PyResult<String> {
	let data = deser_json::from_str::<tg::value::Data>(input).map_err(|error| {
		to_python_error(&tg::error!(!error, "failed to deserialize the value data"))
	})?;
	let value = tg::Value::try_from_data(data).map_err(|error| to_python_error(&error))?;
	Ok(value.to_string())
}

#[pyfunction]
fn yaml_decode(input: &str) -> PyResult<String> {
	let value = deser_yaml::from_str::<deser::de::Recording>(input).map_err(|error| {
		to_python_error(&tg::error!(!error, "failed to decode the string as yaml"))
	})?;
	let output = deser_json::to_string(&value)
		.map_err(|error| to_python_error(&tg::error!(!error, "failed to serialize the value")))?;
	Ok(output)
}

#[pyfunction]
fn yaml_encode(input: &str) -> PyResult<String> {
	let value = deser_json::from_str::<deser::de::Recording>(input)
		.map_err(|error| to_python_error(&tg::error!(!error, "failed to deserialize the value")))?;
	let output = deser_yaml::to_string(&value)
		.map_err(|error| to_python_error(&tg::error!(!error, "failed to encode the value")))?;
	Ok(output)
}

#[pymodule(name = "_native")]
pub fn native(module: &Bound<'_, PyModule>) -> PyResult<()> {
	module.add_class::<Interrupt>()?;
	module.add_function(wrap_pyfunction!(blob_chunk_lengths, module)?)?;
	module.add_function(wrap_pyfunction!(checksum, module)?)?;
	module.add_function(wrap_pyfunction!(graph_leaf_counts, module)?)?;
	module.add_function(wrap_pyfunction!(normalize_object, module)?)?;
	module.add_function(wrap_pyfunction!(object_id, module)?)?;
	module.add_function(wrap_pyfunction!(parse_value, module)?)?;
	module.add_function(wrap_pyfunction!(stringify_value, module)?)?;
	module.add_function(wrap_pyfunction!(yaml_decode, module)?)?;
	module.add_function(wrap_pyfunction!(yaml_encode, module)?)?;
	Ok(())
}

fn to_python_error(error: &tg::Error) -> PyErr {
	pyo3::exceptions::PyValueError::new_err(error.to_string())
}
