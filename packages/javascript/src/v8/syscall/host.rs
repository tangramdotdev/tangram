use {
	super::State,
	bytes::Bytes,
	std::rc::Rc,
	tangram_client::prelude::*,
	tangram_v8::{Serde, Serialize as _},
};

pub fn blob_chunk_lengths(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	args: (Bytes,),
) -> tg::Result<Serde<Vec<usize>>> {
	let (bytes,) = args;
	let lengths = tg::blob::chunks(&bytes)
		.into_iter()
		.map(|range| range.len())
		.collect();
	Ok(Serde(lengths))
}

pub async fn close(state: Rc<State>, args: (i32,)) -> tg::Result<()> {
	let (fd,) = args;
	state.host.close(fd).await
}

pub async fn checksum(
	_state: Rc<State>,
	args: (tg::Either<String, Bytes>, Serde<tg::checksum::Algorithm>),
) -> tg::Result<Serde<tg::Checksum>> {
	let (bytes, Serde(algorithm)) = args;
	let bytes = match &bytes {
		tg::Either::Left(string) => string.as_bytes(),
		tg::Either::Right(bytes) => bytes.as_ref(),
	};
	let mut writer = tg::checksum::Writer::new(algorithm);
	writer.update(bytes);
	let checksum = writer.finalize();
	Ok(Serde(checksum))
}

pub fn current(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	_args: (Option<String>,),
) -> tg::Result<String> {
	let host = tg::host::current().to_owned();
	Ok(host)
}

pub async fn disable_raw_mode(state: Rc<State>, args: (i32,)) -> tg::Result<()> {
	let (fd,) = args;
	state.host.disable_raw_mode(fd).await
}

pub async fn enable_raw_mode(state: Rc<State>, args: (i32,)) -> tg::Result<()> {
	let (fd,) = args;
	state.host.enable_raw_mode(fd).await
}

pub async fn exec(state: Rc<State>, args: (Serde<crate::host::SpawnArg>,)) -> tg::Result<()> {
	let (Serde(arg),) = args;
	state.host.exec(arg).await
}

pub async fn exists(state: Rc<State>, args: (String,)) -> tg::Result<bool> {
	let (path,) = args;
	state.host.exists(path).await
}

pub fn get_tty_size(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	_args: (Option<String>,),
) -> tg::Result<Serde<Option<tg::process::tty::Size>>> {
	Ok(Serde(crate::host::Host::get_tty_size()))
}

pub async fn getxattr(state: Rc<State>, args: (String, String)) -> tg::Result<Option<Bytes>> {
	let (path, name) = args;
	state.host.getxattr(path, name).await
}

pub async fn listxattr(state: Rc<State>, args: (String,)) -> tg::Result<Serde<Vec<String>>> {
	let (path,) = args;
	let names = state.host.listxattr(path).await?;
	Ok(Serde(names))
}

pub fn is_tty(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	args: (i32,),
) -> tg::Result<bool> {
	let (fd,) = args;
	Ok(crate::host::Host::is_tty(fd))
}

pub fn is_foreground_controlling_tty(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	args: (i32,),
) -> tg::Result<bool> {
	let (fd,) = args;
	Ok(crate::host::Host::is_foreground_controlling_tty(fd))
}

pub async fn listen_signal_close(state: Rc<State>, args: (usize,)) -> tg::Result<()> {
	let (token,) = args;
	state.host.listen_signal_close(token).await;
	Ok(())
}

pub async fn listen_signal_read(state: Rc<State>, args: (usize,)) -> tg::Result<bool> {
	let (token,) = args;
	state
		.host
		.listen_signal_read(token)
		.await
		.map(|value| value.is_some())
}

pub async fn listen_signal_open(
	state: Rc<State>,
	args: (Serde<crate::host::SignalKind>,),
) -> tg::Result<usize> {
	let (Serde(kind),) = args;
	state.host.listen_signal_open(kind).await
}

pub fn magic<'s>(
	scope: &mut v8::PinScope<'s, '_>,
	args: &v8::FunctionCallbackArguments,
) -> tg::Result<v8::Local<'s, v8::Value>> {
	let context = scope.get_current_context();
	let state = context.get_slot::<State>().unwrap().clone();
	let arg = args.get(1);
	let function = v8::Local::<v8::Function>::try_from(arg)
		.ok()
		.ok_or_else(|| tg::error!("expected a function"))?;
	let modules = state.modules.borrow();
	let mut module = None;
	for module_ in modules.iter() {
		if let Some(v8_module) = &module_.v8 {
			let v8_module = v8::Local::new(scope, v8_module);
			if v8_module.script_id() == Some(function.get_script_origin(scope).script_id()) {
				module = Some(module_.data.clone());
			}
		}
	}
	let module = module.ok_or_else(|| tg::error!("failed to find the module for the function"))?;
	let export = Some(function.get_name(scope).to_rust_string_lossy(scope));
	let output = crate::MagicOutput { export, module };
	let value = Serde(output).serialize(scope)?;
	Ok(value)
}

pub async fn mkdtemp(state: Rc<State>, _args: (Option<String>,)) -> tg::Result<String> {
	state.host.mkdtemp().await
}

pub fn graph_leaf_counts(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	args: (Serde<tg::graph::data::Leaf>,),
) -> tg::Result<Serde<Vec<usize>>> {
	let (Serde(leaf),) = args;
	let counts = tg::graph::data::Leaf::counts(&leaf.nodes);
	Ok(Serde(counts))
}

pub fn object_id(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	args: (Serde<tg::object::Data>,),
) -> tg::Result<Serde<tg::object::Id>> {
	let (Serde(data),) = args;
	let bytes = data.serialize()?;
	data.check_limits(bytes.len())?;
	let id = tg::object::Id::new(data.kind(), &bytes);
	Ok(Serde(id))
}

pub fn parallelism(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	_args: (Option<String>,),
) -> tg::Result<usize> {
	Ok(crate::host::Host::parallelism())
}

pub fn random_bytes(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	args: (usize,),
) -> tg::Result<Bytes> {
	let (length,) = args;
	Ok(crate::host::Host::random_bytes(length))
}

pub fn value_parse(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	args: (String,),
) -> tg::Result<Serde<tg::value::Data>> {
	let (value,) = args;
	let value = value
		.parse::<tg::Value>()
		.map_err(|error| tg::error!(!error, "failed to parse the value"))?;
	Ok(Serde(value.to_data()))
}

pub fn value_stringify(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	args: (Serde<tg::value::Data>,),
) -> tg::Result<String> {
	let (value,) = args;
	let Serde(value) = value;
	let value = tg::Value::try_from_data(value)
		.map_err(|error| tg::error!(!error, "failed to convert the value"))?;
	Ok(value.to_string())
}

pub async fn read(
	state: Rc<State>,
	args: (i32, Option<usize>, Option<usize>),
) -> tg::Result<Option<Bytes>> {
	let (fd, length, stopper) = args;
	state.host.read(fd, length, stopper).await
}

pub async fn read_file(state: Rc<State>, args: (String,)) -> tg::Result<Bytes> {
	let (path,) = args;
	state.host.read_file(path).await
}

pub async fn remove(state: Rc<State>, args: (String,)) -> tg::Result<()> {
	let (path,) = args;
	state.host.remove(path).await
}

pub async fn signal(state: Rc<State>, args: (u32, Serde<tg::process::Signal>)) -> tg::Result<()> {
	let (pid, Serde(signal)) = args;
	state.host.signal(pid, signal).await
}

pub async fn sleep(state: Rc<State>, args: (f64, Option<usize>)) -> tg::Result<()> {
	let (duration, stopper) = args;
	state.host.sleep(duration, stopper).await
}

pub async fn spawn(
	state: Rc<State>,
	args: (Serde<crate::host::SpawnArg>,),
) -> tg::Result<Serde<crate::host::SpawnOutput>> {
	let (Serde(arg),) = args;
	let output = state.host.spawn(arg).await?;
	Ok(Serde(output))
}

pub async fn stopper_close(state: Rc<State>, args: (usize,)) -> tg::Result<()> {
	let (stopper,) = args;
	state.host.stopper_close(stopper).await
}

pub async fn stopper_open(state: Rc<State>, _args: (Option<String>,)) -> tg::Result<usize> {
	state.host.stopper_open().await
}

pub async fn stopper_stop(state: Rc<State>, args: (usize,)) -> tg::Result<()> {
	let (stopper,) = args;
	state.host.stopper_stop(stopper).await
}

pub async fn wait(
	state: Rc<State>,
	args: (u32, Option<usize>),
) -> tg::Result<Serde<crate::host::Outcome>> {
	let (pid, stopper) = args;
	let outcome = state.host.wait(pid, stopper).await?;
	Ok(Serde(outcome))
}

pub async fn write(state: Rc<State>, args: (i32, Bytes)) -> tg::Result<()> {
	let (fd, bytes) = args;
	state.host.write(fd, bytes).await
}

pub fn write_sync(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	args: (i32, Bytes),
) -> tg::Result<()> {
	let (fd, bytes) = args;
	crate::host::Host::write_sync(fd, bytes.as_ref())
}
