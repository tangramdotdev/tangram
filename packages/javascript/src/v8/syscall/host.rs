use {
	super::State,
	bytes::Bytes,
	std::rc::Rc,
	tangram_client::prelude::*,
	tangram_v8::{Deser, Serialize as _},
};

pub fn blob_chunk_lengths(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	args: (Bytes,),
) -> tg::Result<Deser<Vec<usize>>> {
	let (bytes,) = args;
	let lengths = tg::blob::chunks(&bytes)
		.into_iter()
		.map(|range| range.len())
		.collect();
	Ok(Deser(lengths))
}

pub async fn close(state: Rc<State>, args: (i32,)) -> tg::Result<()> {
	let (fd,) = args;
	state.host.close(fd).await
}

pub async fn checksum(
	_state: Rc<State>,
	args: (tg::Either<String, Bytes>, Deser<tg::checksum::Algorithm>),
) -> tg::Result<Deser<tg::Checksum>> {
	let (bytes, Deser(algorithm)) = args;
	let bytes = match &bytes {
		tg::Either::Left(string) => string.as_bytes(),
		tg::Either::Right(bytes) => bytes.as_ref(),
	};
	let mut writer = tg::checksum::Writer::new(algorithm);
	writer.update(bytes);
	let checksum = writer.finalize();
	Ok(Deser(checksum))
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

pub async fn exec(state: Rc<State>, args: (Deser<crate::host::SpawnArg>,)) -> tg::Result<()> {
	let (Deser(arg),) = args;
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
) -> tg::Result<Deser<Option<tg::process::tty::Size>>> {
	Ok(Deser(crate::host::Host::get_tty_size()))
}

pub async fn getxattr(state: Rc<State>, args: (String, String)) -> tg::Result<Option<Bytes>> {
	let (path, name) = args;
	state.host.getxattr(path, name).await
}

pub async fn listxattr(state: Rc<State>, args: (String,)) -> tg::Result<Deser<Vec<String>>> {
	let (path,) = args;
	let names = state.host.listxattr(path).await?;
	Ok(Deser(names))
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
	args: (Deser<crate::host::SignalKind>,),
) -> tg::Result<usize> {
	let (Deser(kind),) = args;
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
	let value = Deser(output).serialize(scope)?;
	Ok(value)
}

pub async fn mkdtemp(state: Rc<State>, _args: (Option<String>,)) -> tg::Result<String> {
	state.host.mkdtemp().await
}

pub fn graph_leaf_counts(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	args: (Deser<tg::graph::data::Leaf>,),
) -> tg::Result<Deser<Vec<usize>>> {
	let (Deser(leaf),) = args;
	let counts = tg::graph::data::Leaf::counts(&leaf.nodes);
	Ok(Deser(counts))
}

pub fn object_id(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	args: (Deser<tg::object::Data>,),
) -> tg::Result<Deser<tg::object::Id>> {
	let (Deser(data),) = args;
	let bytes = data.serialize()?;
	data.check_limits(bytes.len())?;
	let id = tg::object::Id::new(data.kind(), &bytes);
	Ok(Deser(id))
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
) -> tg::Result<Deser<tg::value::Data>> {
	let (value,) = args;
	let value = value
		.parse::<tg::Value>()
		.map_err(|error| tg::error!(!error, "failed to parse the value"))?;
	Ok(Deser(value.to_data()))
}

pub fn value_stringify(
	_state: Rc<State>,
	_scope: &mut v8::PinScope<'_, '_>,
	args: (Deser<tg::value::Data>,),
) -> tg::Result<String> {
	let (value,) = args;
	let Deser(value) = value;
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

pub async fn signal(state: Rc<State>, args: (u32, Deser<tg::process::Signal>)) -> tg::Result<()> {
	let (pid, Deser(signal)) = args;
	state.host.signal(pid, signal).await
}

pub async fn sleep(state: Rc<State>, args: (f64, Option<usize>)) -> tg::Result<()> {
	let (duration, stopper) = args;
	state.host.sleep(duration, stopper).await
}

pub async fn spawn(
	state: Rc<State>,
	args: (Deser<crate::host::SpawnArg>,),
) -> tg::Result<Deser<crate::host::SpawnOutput>> {
	let (Deser(arg),) = args;
	let output = state.host.spawn(arg).await?;
	Ok(Deser(output))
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
) -> tg::Result<Deser<crate::host::Outcome>> {
	let (pid, stopper) = args;
	let outcome = state.host.wait(pid, stopper).await?;
	Ok(Deser(outcome))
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
