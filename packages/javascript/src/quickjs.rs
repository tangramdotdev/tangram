use {
	self::{
		module::{Loader, Resolver},
		syscall::syscall,
	},
	crate::Outcome,
	futures::future,
	rquickjs::{self as qjs, CatchResultExt as _},
	sourcemap::SourceMap,
	std::{
		cell::{OnceCell, RefCell},
		collections::HashMap,
		pin::pin,
		rc::Rc,
		sync::Arc,
		task::Poll,
	},
	tangram_client::prelude::*,
	tangram_quickjs::{Deserialize as _, Serde},
};

mod error;
mod module;
mod syscall;
mod types;

const BYTECODE: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/main.bytecode"));

const SOURCE_MAP: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/main.js.map"));

pub struct Runtime {
	context: qjs::AsyncContext,
	repl: Option<crate::repl::Receiver>,
	#[expect(clippy::struct_field_names)]
	runtime: qjs::AsyncRuntime,
	state: Rc<State>,
}

struct State {
	arg: crate::Arg,
	global_source_map: OnceCell<Option<SourceMap>>,
	graphs: Arc<tangram_compiler::graphs::Graphs>,
	host: crate::host::Host,
	http2: Arc<crate::http2::Http2>,
	instance: tg::instance::dynamic::Instance,
	main_runtime_handle: tokio::runtime::Handle,
	module_indices: RefCell<HashMap<String, usize>>,
	modules: RefCell<Vec<Module>>,
	preloaded: RefCell<crate::module::Modules>,
	rejections: tokio::sync::watch::Sender<Vec<Rejection>>,
}

#[derive(Clone)]
struct Rejection {
	error: tg::Error,
	promise: qjs::Persistent<qjs::Value<'static>>,
}

#[derive(Clone)]
struct StateHandle(Rc<State>);

#[derive(Clone, Debug)]
struct Module {
	module: tg::module::Data,
	source_map: Option<SourceMap>,
}

pub async fn run(arg: crate::Arg) -> tg::Result<Outcome> {
	let runtime = Runtime::new(arg).await?;
	let value = runtime.start().await?;
	let result = runtime.resolve(&value).await;
	let outcome = match result {
		Ok(output) => Outcome {
			checksum: None,
			error: None,
			exit: 0,
			output: Some(output),
		},
		Err(error) => Outcome {
			checksum: None,
			error: Some(error),
			exit: 1,
			output: None,
		},
	};
	Ok(outcome)
}

impl Runtime {
	pub async fn new(mut arg: crate::Arg) -> tg::Result<Self> {
		let repl = arg.repl.take();

		// Create the runtime.
		let runtime = qjs::AsyncRuntime::new()
			.map_err(|error| tg::error!(!error, "failed to create the QuickJS runtime"))?;

		// Set the resolver and loader.
		runtime.set_loader(Resolver, Loader).await;

		// Create the rejection channel.
		let (rejections, _) = tokio::sync::watch::channel(Vec::new());

		// Set the promise rejection tracker.
		runtime
			.set_host_promise_rejection_tracker(Some(Box::new(
				move |ctx, promise, reason, handled| {
					let Some(state) = ctx.userdata::<StateHandle>().map(|state| state.clone())
					else {
						return;
					};
					let promise = qjs::Persistent::save(&ctx, promise);
					if handled {
						state.rejections.send_modify(|rejections| {
							rejections.retain(|rejection| rejection.promise != promise);
						});
						return;
					}
					let error = self::error::from_exception(&state, &ctx, &reason)
						.unwrap_or_else(|| tg::error!("failed to get the exception"));
					let rejection = Rejection { error, promise };
					state
						.rejections
						.send_modify(|rejections| rejections.push(rejection));
				},
			)))
			.await;

		// Create the context.
		let context = qjs::AsyncContext::full(&runtime)
			.await
			.map_err(|error| tg::error!(!error, "failed to create the context"))?;

		// Create the state.
		let global_source_map = OnceCell::new();
		let instance = arg.instance.clone();
		let host = crate::host::Host::new(arg.main_runtime_handle.clone());
		let http2 = Arc::new(crate::http2::Http2::new(
			arg.http.coalescing_target_size,
			arg.http.connect_timeout,
			arg.http.http2,
			arg.main_runtime_handle.clone(),
		));
		let main_runtime_handle = arg.main_runtime_handle.clone();
		let modules = RefCell::new(Vec::new());
		let preloaded = RefCell::default();
		let state = Rc::new(State {
			arg,
			global_source_map,
			graphs: Arc::new(tangram_compiler::graphs::Graphs::default()),
			host,
			http2,
			instance,
			main_runtime_handle,
			module_indices: RefCell::new(HashMap::new()),
			modules,
			preloaded,
			rejections,
		});

		// Init.
		Self::init(&context, &state).await?;

		let runtime = Self {
			context,
			repl,
			runtime,
			state,
		};

		Ok(runtime)
	}

	async fn init(context: &qjs::AsyncContext, state: &Rc<State>) -> tg::Result<()> {
		let state = state.clone();
		context
			.with(move |ctx| {
				// Store the state in the context's userdata.
				ctx.store_userdata(StateHandle(state.clone()))
					.map_err(|_| tg::error!("failed to store the state in the context"))?;

				// Load the bytecode.
				let main_module = unsafe { qjs::Module::load(ctx.clone(), BYTECODE) }
					.catch(&ctx)
					.map_err(|error| self::error::from_catch(&state, &ctx, error))?;

				// Evaluate the module.
				let (_evaluated_module, _promise) = main_module
					.eval()
					.catch(&ctx)
					.map_err(|error| self::error::from_catch(&state, &ctx, error))?;

				// Register the syscall function.
				let globals = ctx.globals();
				let syscall_function = qjs::Function::new(ctx.clone(), syscall)
					.catch(&ctx)
					.map_err(|error| self::error::from_catch(&state, &ctx, error))?;
				globals
					.set("syscall", syscall_function)
					.catch(&ctx)
					.map_err(|error| self::error::from_catch(&state, &ctx, error))?;

				// Register the prepareStackTrace callback on Error.
				let error_constructor = globals
					.get::<_, qjs::Object>("Error")
					.catch(&ctx)
					.map_err(|error| self::error::from_catch(&state, &ctx, error))?;
				let prepare_stack_trace_function =
					qjs::Function::new(ctx.clone(), self::error::prepare_stack_trace)
						.catch(&ctx)
						.map_err(|error| self::error::from_catch(&state, &ctx, error))?;
				error_constructor
					.set("prepareStackTrace", prepare_stack_trace_function)
					.catch(&ctx)
					.map_err(|error| self::error::from_catch(&state, &ctx, error))?;

				// Build the arg object.
				let arg = qjs::Object::new(ctx.clone())
					.catch(&ctx)
					.map_err(|error| self::error::from_catch(&state, &ctx, error))?;
				arg.set("args", Serde(&state.arg.args))
					.catch(&ctx)
					.map_err(|error| self::error::from_catch(&state, &ctx, error))?;
				arg.set(
					"cwd",
					state
						.arg
						.cwd
						.to_str()
						.ok_or_else(|| tg::error!("invalid cwd"))?,
				)
				.catch(&ctx)
				.map_err(|error| self::error::from_catch(&state, &ctx, error))?;
				arg.set("env", Serde(&state.arg.env))
					.catch(&ctx)
					.map_err(|error| self::error::from_catch(&state, &ctx, error))?;
				arg.set("export", state.arg.export.as_deref())
					.catch(&ctx)
					.map_err(|error| self::error::from_catch(&state, &ctx, error))?;
				arg.set("module", Serde(&state.arg.module))
					.catch(&ctx)
					.map_err(|error| self::error::from_catch(&state, &ctx, error))?;

				// Get the init function.
				let init: qjs::Function = globals
					.get("init")
					.catch(&ctx)
					.map_err(|error| self::error::from_catch(&state, &ctx, error))?;

				// Call the init function.
				init.call::<_, ()>((arg,))
					.catch(&ctx)
					.map_err(|error| self::error::from_catch(&state, &ctx, error))?;

				Ok(())
			})
			.await
	}

	async fn start(&self) -> tg::Result<qjs::Persistent<qjs::Value<'static>>> {
		let state = self.state.clone();
		self.context
			.with(move |ctx| {
				let globals = ctx.globals();

				// Get the start function.
				let start: qjs::Function = globals
					.get("start")
					.catch(&ctx)
					.map_err(|error| self::error::from_catch(&state, &ctx, error))?;

				// Call the start function.
				let value: qjs::Value = start
					.call(())
					.catch(&ctx)
					.map_err(|error| self::error::from_catch(&state, &ctx, error))?;

				Ok(qjs::Persistent::save(&ctx, value))
			})
			.await
	}

	pub async fn resolve(
		&self,
		value: &qjs::Persistent<qjs::Value<'static>>,
	) -> tg::Result<tg::Value> {
		let context = self.context.clone();
		let state = self.state.clone();
		let value = value.clone();
		let future = context.async_with(async move |ctx| {
			let value = value
				.restore(&ctx)
				.catch(&ctx)
				.map_err(|error| self::error::from_catch(&state, &ctx, error))?;

			// Get the promise and await its result.
			let promise = value
				.as_promise()
				.ok_or_else(|| tg::error!("expected a promise"))?;
			let value = promise
				.clone()
				.into_future::<qjs::Value>()
				.await
				.catch(&ctx)
				.map_err(|error| self::error::from_catch(&state, &ctx, error))?;

			// Deserialize the resolved value while preserving conversion errors.
			let value = Serde::<tg::value::Data>::deserialize(&ctx, value)?;
			Ok(value)
		});
		let future = async {
			match future.await {
				Ok(result) => result,
				Err(error) => Err(self.job_error(error).await),
			}
		};
		let mut rejections = self.state.rejections.subscribe();
		let rejection = async {
			loop {
				drop(
					rejections
						.wait_for(|rejections| !rejections.is_empty())
						.await
						.map_err(|error| {
							tg::error!(!error, "failed to receive the promise rejection")
						})?,
				);
				// Allow the current microtask checkpoint to attach rejection handlers.
				self.drain_jobs().await?;
				if let Some(rejection) = rejections.borrow().first() {
					return Ok::<_, tg::Error>(rejection.error.clone());
				}
			}
		};
		let execution = async {
			match future::select(pin!(future), pin!(rejection)).await {
				future::Either::Left((result, _)) => result,
				future::Either::Right((Ok(error) | Err(error), _)) => Err(error),
			}
		};
		let mut execution = pin!(execution);
		let mut pending = pin!(self.runtime.is_job_pending());
		let result = future::poll_fn(|cx| {
			if let Poll::Ready(result) = execution.as_mut().poll(cx) {
				return Poll::Ready(result);
			}
			match pending.as_mut().poll(cx) {
				Poll::Pending => Poll::Pending,
				Poll::Ready(false) => Poll::Ready(Err(crate::unresolved_promise_error())),
				Poll::Ready(true) => {
					pending.set(self.runtime.is_job_pending());
					Poll::Pending
				},
			}
		})
		.await;
		self.drain_jobs().await?;
		if let Some(rejection) = self.state.rejections.borrow().first() {
			return Err(rejection.error.clone());
		}

		let Serde(data) = result?;
		tg::Value::try_from(data)
	}

	pub async fn run(&mut self) -> tg::Result<()> {
		if let Some(mut repl) = self.repl.take() {
			while let Some(command) = repl.recv().await {
				let crate::repl::Command { source, response } = command;
				let result = self.evaluate_repl(source).await;
				let _ = response.send(result);
			}
		}
		Ok(())
	}

	async fn evaluate_repl(&self, source: String) -> tg::Result<()> {
		let state = self.state.clone();
		let result = self
			.context
			.async_with(async move |ctx| {
				let promise = {
					let mut options = qjs::context::EvalOptions::default();
					options.strict = false;
					options.backtrace_barrier = true;
					options.promise = true;
					let module = tg::module::Data {
						kind: tg::module::Kind::JavaScript,
						referent: tg::Referent::with_node(tg::module::data::Source::Path(
							state.arg.cwd.join("<repl>.tg.js"),
						)),
					};
					options.filename = Some(module.to_string());
					ctx.eval_with_options::<qjs::Promise, _>(source, options)
				}
				.catch(&ctx)
				.map_err(|error| self::error::from_catch(&state, &ctx, error))?;
				let value = promise
					.into_future::<qjs::Value>()
					.await
					.catch(&ctx)
					.map_err(|error| self::error::from_catch(&state, &ctx, error))?;
				let value = if let Some(object) = value.as_object()
					&& object
						.contains_key("value")
						.catch(&ctx)
						.map_err(|error| self::error::from_catch(&state, &ctx, error))?
				{
					object
						.get("value")
						.catch(&ctx)
						.map_err(|error| self::error::from_catch(&state, &ctx, error))?
				} else {
					value
				};
				let globals = ctx.globals();
				globals
					.set("_", value.clone())
					.catch(&ctx)
					.map_err(|error| self::error::from_catch(&state, &ctx, error))?;
				let console = globals
					.get::<_, qjs::Object>("console")
					.catch(&ctx)
					.map_err(|error| self::error::from_catch(&state, &ctx, error))?;
				let log = console
					.get::<_, qjs::Function>("log")
					.catch(&ctx)
					.map_err(|error| self::error::from_catch(&state, &ctx, error))?;
				log.call::<_, ()>((value,))
					.catch(&ctx)
					.map_err(|error| self::error::from_catch(&state, &ctx, error))?;
				Ok(())
			})
			.await;
		match result {
			Ok(result) => result,
			Err(error) => Err(self.job_error(error).await),
		}
	}

	async fn drain_jobs(&self) -> tg::Result<()> {
		let state = self.state.clone();
		self.context
			.with(move |ctx| {
				ctx.drain_jobs()
					.map_err(|error| self::error::from_job_error(&state, &ctx, &error))
			})
			.await
	}

	async fn job_error(&self, error: qjs::JobError) -> tg::Error {
		let state = self.state.clone();
		self.context
			.with(move |ctx| self::error::from_job_error(&state, &ctx, &error))
			.await
	}
}

impl State {
	/// Get the index of a module with the same identity, ignoring tokens.
	fn module_index(&self, module: &tg::module::Data) -> Option<usize> {
		let key = module.without_token().to_string();
		self.module_indices.borrow().get(&key).copied()
	}

	/// Add a module and record its index.
	fn push_module(&self, module: Module) {
		let mut modules = self.modules.borrow_mut();
		let key = module.module.without_token().to_string();
		self.module_indices.borrow_mut().insert(key, modules.len());
		modules.push(module);
	}

	#[must_use]
	fn global_source_map(&self) -> Option<&SourceMap> {
		self.global_source_map
			.get_or_init(|| SourceMap::from_slice(SOURCE_MAP).ok())
			.as_ref()
	}
}

impl Drop for Runtime {
	fn drop(&mut self) {
		// Release promise handles before the runtime and its context are destroyed.
		self.state.rejections.send_replace(Vec::new());
	}
}

impl std::ops::Deref for StateHandle {
	type Target = State;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

unsafe impl qjs::JsLifetime<'_> for StateHandle {
	type Changed<'to> = StateHandle;
}
