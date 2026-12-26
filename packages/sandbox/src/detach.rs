use {
	crate::{Arg, Backend, Client, Sandbox, State, cgroup::Cgroup, filesystem, server::Server},
	std::{
		os::{
			fd::{AsFd as _, AsRawFd as _, OwnedFd},
			unix::{
				fs::PermissionsExt as _,
				net::{UnixListener, UnixStream},
			},
		},
		path::{Path, PathBuf},
		sync::{
			Arc, Mutex,
			atomic::{AtomicBool, AtomicU64, Ordering},
		},
		time::{Duration, SystemTime},
	},
	tangram_client::prelude::*,
	tangram_http::{
		body::Boxed as BoxBody,
		request::builder::Ext as _,
		response::{Ext as _, builder::Ext as _},
	},
};

mod upgrade;

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct Detached {
	accounting: Option<crate::usage::Checkpoint>,
	cgroup: Option<PathBuf>,
	#[deser(as = Option<deser_serde::Serde>)]
	deadline: Option<SystemTime>,
	files: usize,
	pub index: u64,
	network: Option<Network>,
	next_process_index: u64,
	pid: u32,

	#[deser(skip)]
	reservation: Option<Arc<Mutex<Option<crate::network::veth::Reservation>>>>,

	start_time: u64,
	pub vfs: Option<Arc<str>>,
}

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
enum Network {
	Pasta,
	Veth {
		addr: std::net::Ipv4Addr,
		#[deser(as = deser::adapters::DisplayFromStr)]
		firewall: crate::network::Firewall,
		ports: bool,
	},
}

impl Detached {
	pub fn reserve_network(&mut self, pool: &crate::network::ip::Pool, path: &Path) {
		let Some(Network::Veth {
			addr,
			firewall,
			ports,
		}) = self.network
		else {
			return;
		};
		let reservation =
			crate::network::veth::Reservation::new(pool, addr, firewall, path, self.index, ports);
		self.reservation = Some(Arc::new(Mutex::new(Some(reservation))));
	}
}

pub(crate) struct Disconnect {
	deadline: Option<tokio::time::Instant>,
	files: usize,
	timeout: Duration,
}

impl Server {
	pub(crate) async fn serve_detachable(&self) -> tg::Result<()> {
		// Receive the private listener after the launcher has closed its setup descriptors.
		let socket = std::io::stdin()
			.as_fd()
			.try_clone_to_owned()
			.map_err(|error| tg::error!(!error, "failed to duplicate the launch socket"))?;
		let listener = UnixListener::from(filesystem::receive(&socket)?);
		// Keep the guest API listener alive because its bind mount refers to the original socket.
		let api = filesystem::receive(&socket)?;
		drop(socket);
		let listener = tokio::net::UnixListener::from_std(listener)
			.map_err(|error| tg::error!(!error, "failed to register the control listener"))?;
		let mut timeout = Duration::from_secs(30);
		let mut files = Vec::new();
		let mut first = true;
		loop {
			let accept = async {
				let (mut stream, _) = listener
					.accept()
					.await
					.map_err(|error| tg::error!(!error, "failed to accept the runner"))?;
				if !first {
					// Return the descriptors on a dedicated upgraded connection.
					let exchange = upgrade::accept(stream, http::Method::GET).await?;
					let root = std::fs::File::open("/")
						.map_err(|error| tg::error!(!error, "failed to open the sandbox root"))?;
					files.push(root.into());
					files.push(
						api.try_clone().map_err(|error| {
							tg::error!(!error, "failed to duplicate the listener")
						})?,
					);
					upgrade::send(exchange, &files).await?;
					files.clear();
					stream = listener
						.accept()
						.await
						.map_err(|error| tg::error!(!error, "failed to accept the runner"))?
						.0;
				}
				Ok::<_, tg::Error>(stream)
			};
			let Ok(result) = tokio::time::timeout(timeout, accept).await else {
				break;
			};
			first = false;
			let control = self.serve_stream(result?);
			tokio::pin!(control);
			tokio::select! {
				() = &mut control => {},
				incoming = listener.accept() => {
					let stream = incoming
						.map_err(|error| tg::error!(!error, "failed to accept the descriptor exchange"))?.0;
					let count = self.detach.borrow().as_ref()
						.ok_or_else(|| tg::error!("unexpected descriptor exchange"))?.files;
					files = tokio::time::timeout(Duration::from_secs(10), async {
						let stream = upgrade::accept(stream, http::Method::PUT).await?;
						upgrade::receive(stream, count).await
					}).await.map_err(|error| tg::error!(!error, "timed out receiving descriptors"))??;
					control.await;
				},
			}
			if self.stopper.stopped() {
				break;
			}
			let Some(disconnect) = self.detach.send_replace(None) else {
				break;
			};
			timeout = disconnect.timeout;
			if let Some(deadline) = disconnect.deadline {
				timeout =
					timeout.min(deadline.saturating_duration_since(tokio::time::Instant::now()));
			}
		}
		Ok(())
	}

	pub(crate) async fn detach_request(
		&self,
		request: http::Request<BoxBody>,
	) -> tg::Result<http::Response<BoxBody>> {
		let duration = request
			.headers()
			.get("x-tg-detach-millis")
			.and_then(|value| value.to_str().ok())
			.and_then(|value| value.parse().ok())
			.ok_or_else(|| tg::error!("missing the detach timeout"))?;
		let deadline = request
			.headers()
			.get("x-tg-remaining-millis")
			.map(|value| {
				value
					.to_str()
					.ok()
					.and_then(|value| value.parse().ok())
					.ok_or_else(|| tg::error!("invalid remaining sandbox duration"))
			})
			.transpose()?
			.and_then(|millis| {
				tokio::time::Instant::now().checked_add(Duration::from_millis(millis))
			});
		let files = request
			.headers()
			.get("x-tg-files")
			.and_then(|value| value.to_str().ok())
			.and_then(|value| value.parse::<usize>().ok())
			.filter(|count| *count <= 8)
			.ok_or_else(|| tg::error!("invalid descriptor count"))?;
		if let Some(value) = request.headers().get("x-tg-queues") {
			let count = value
				.to_str()
				.ok()
				.and_then(|s| s.parse::<usize>().ok())
				.filter(|count| *count <= libc::CPU_SETSIZE as usize)
				.ok_or_else(|| tg::error!("invalid FUSE queue count"))?;
			let prefix = request
				.headers()
				.get("x-tg-prefix")
				.and_then(|v| v.to_str().ok())
				.filter(|s| s.starts_with(".tangram-") && !s.contains('/'))
				.ok_or_else(|| tg::error!("invalid FUSE lookup prefix"))?;
			// Keep each queue occupied until the replacement runner commits the lookup.
			for cpu in 0..count {
				let path = format!("/opt/tangram/store/{prefix}{cpu}");
				std::thread::Builder::new()
					.stack_size(128 * 1024)
					.spawn(move || {
						if crate::cgroup::set_process_affinity(&[cpu]).is_ok() {
							std::fs::symlink_metadata(path).ok();
						}
					})
					.map_err(|error| tg::error!(!error, "failed to start the FUSE lookup"))?;
			}
		}
		let disconnect = Disconnect {
			deadline,
			files,
			timeout: Duration::from_millis(duration),
		};
		self.detach.send_replace(Some(disconnect));
		let response = http::Response::builder().empty().unwrap().boxed_body();
		Ok(response)
	}
}

impl Sandbox {
	#[must_use]
	pub fn can_detach(&self) -> bool {
		matches!(self.0.arg.backend, Backend::Builtin)
			&& matches!(
				*self.0.network.lock().unwrap(),
				None | Some(
					crate::network::Network::Host
						| crate::network::Network::Pasta(_)
						| crate::network::Network::Veth(_)
				)
			)
			&& !self.0.stopped.load(Ordering::Acquire)
	}

	/// Release the launcher only after the runner has persisted its handoff.
	pub async fn detach(&self) -> tg::Result<()> {
		let sender = self
			.0
			.kill
			.lock()
			.unwrap()
			.take()
			.ok_or_else(|| tg::error!("the sandbox has stopped"))?;
		sender
			.send(())
			.map_err(|()| tg::error!("the sandbox launcher exited"))?;
		if let Some(cgroup) = self.0.cgroup.lock().await.take() {
			cgroup.detach();
		}
		match self.0.network.lock().unwrap().as_mut() {
			Some(crate::network::Network::Veth(network)) => network.detach(),
			Some(crate::network::Network::Pasta(network)) => network.detach(),
			_ => {},
		}
		self.0.client.disconnect().await?;
		Ok(())
	}

	pub async fn prepare_detach(
		&self,
		timeout: Duration,
		queues: Option<(String, usize)>,
	) -> tg::Result<Detached> {
		if !self.can_detach() {
			return Err(tg::error!("cannot detach the sandbox"));
		}
		let _guard = self.0.destroy.lock().await;
		let pid = self.0.pid;
		let start_time = start_time(pid)?;
		let network = match self.0.network.lock().unwrap().as_ref() {
			Some(crate::network::Network::Veth(network)) => Some(Network::Veth {
				addr: network.guest_ip(),
				firewall: self.0.arg.firewall,
				ports: self
					.0
					.arg
					.network
					.as_ref()
					.is_some_and(|network| !network.ports().is_empty()),
			}),
			Some(crate::network::Network::Pasta(_)) => Some(Network::Pasta),
			_ => None,
		};
		let files = usize::from(queues.is_some()) * 2 + usize::from(network.is_some());
		let request = http::Request::builder()
			.method(http::Method::POST)
			.uri("/detach")
			.header("x-tg-files", files.to_string())
			.header("x-tg-detach-millis", timeout.as_millis().to_string());
		let request = if let Some((prefix, count)) = queues {
			request
				.header("x-tg-queues", count.to_string())
				.header("x-tg-prefix", prefix)
		} else {
			request
		};
		let deadline = self.0.deadline.get().copied();
		let request = if let Some(deadline) = deadline {
			let remaining = deadline
				.duration_since(SystemTime::now())
				.unwrap_or_default();
			request.header("x-tg-remaining-millis", remaining.as_millis().to_string())
		} else {
			request
		};
		let request = request.empty().unwrap();
		let response = self.0.client.send(request).await?;
		if !response.status().is_success() {
			return Err(tg::error!("the sandbox refused to detach"));
		}
		response
			.bytes()
			.await
			.map_err(|error| tg::error!(!error, "failed to read the detach response"))?;
		let accounting = match self.0.accounting.lock().await.as_mut() {
			Some(accounting) => Some(accounting.checkpoint().await?),
			None => None,
		};
		let cgroup = self.0.cgroup.lock().await.as_ref().map(Cgroup::path);
		let next_process_index = self.0.next_process_index.load(Ordering::Acquire);
		let detached = Detached {
			accounting,
			cgroup,
			deadline,
			files,
			index: self.0.arg.index,
			network,
			next_process_index,
			pid,
			reservation: None,
			start_time,
			vfs: None,
		};
		Ok(detached)
	}

	pub async fn send_files(&self, mut files: Vec<OwnedFd>) -> tg::Result<()> {
		match self.0.network.lock().unwrap().as_ref() {
			Some(crate::network::Network::Veth(network)) => files.push(network.lock()?),
			Some(crate::network::Network::Pasta(network)) => files.push(network.pidfd()?),
			_ => {},
		}
		if !files.is_empty() {
			tokio::time::timeout(self.0.arg.connect_timeout, async {
				let stream = upgrade::connect(&self.0.arg.path, http::Method::PUT).await?;
				upgrade::send(stream, &files).await
			})
			.await
			.map_err(|error| tg::error!(!error, "timed out transferring the descriptors"))??;
		}
		Ok(())
	}

	pub async fn reattach(
		arg: Arg,
		detached: Detached,
	) -> tg::Result<(Self, tokio::net::UnixListener, Vec<OwnedFd>)> {
		use rustix::process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal};
		let pid = detached.pid;
		let process = Pid::from_raw(
			pid.try_into()
				.map_err(|error| tg::error!(!error, "invalid launcher pid"))?,
		)
		.ok_or_else(|| tg::error!("invalid launcher pid"))?;
		let fd = pidfd_open(process, PidfdFlags::empty())
			.map_err(|error| tg::error!(!error, "failed to open the launcher pidfd"))?;
		if start_time(pid)? != detached.start_time {
			return Err(tg::error!("the sandbox launcher was replaced"));
		}
		// SAFETY: The owned pidfd stays open and is used only for readiness and signaling.
		let fd = unsafe { tokio::io::unix::AsyncFd::register(fd) }
			.map_err(|error| tg::error!(!error, "failed to watch the sandbox launcher"))?;

		// Reopen the host view without modifying the mounted filesystem.
		let path = Self::host_filesystem_path_from_root(&arg.path);
		let filesystem = if matches!(arg.resources.ids, crate::Ids::Mapped(_)) {
			Some(filesystem::Filesystem::new(filesystem::open(&path)?))
		} else {
			None
		};
		let storage = if let Some(resource) = arg.storage {
			let project = arg
				.resources
				.filesystem_project_id
				.ok_or_else(|| tg::error!("missing the filesystem project"))?;
			let pool = arg
				.storage_pool
				.as_ref()
				.ok_or_else(|| tg::error!("missing the storage pool"))?;
			let allocation = pool.allocate(resource, Some(project))?;
			allocation.bind(filesystem::control(&path, project)?)?;
			Some(allocation)
		} else {
			None
		};

		// Reclaim the root and establish a fresh HTTP connection.
		let (client, root, api, mut files) = tokio::time::timeout(arg.connect_timeout, async {
			let exchange = upgrade::connect(&arg.path, http::Method::GET).await?;
			let mut files = upgrade::receive(exchange, detached.files + 2).await?;
			let api = files.pop().unwrap();
			let root = files.pop().unwrap();
			let directory = directory(&arg.path)?;
			let stream = tokio::net::UnixStream::connect(address(&directory))
				.await
				.map_err(|error| tg::error!(!error, "failed to reconnect to the sandbox"))?;
			let api = UnixListener::from(api);
			let api = tokio::net::UnixListener::from_std(api)
				.map_err(|error| tg::error!(!error, "failed to register the guest listener"))?;

			let client = Client::with_stream(stream, arg.http2, arg.request_timeout).await?;
			Ok::<_, tg::Error>((client, root, api, files))
		})
		.await
		.map_err(|error| tg::error!(!error, "timed out reattaching to the sandbox"))??;
		let network = if let Some(network) = detached.network {
			let fd = files
				.pop()
				.ok_or_else(|| tg::error!("missing the network descriptor"))?;
			match network {
				Network::Pasta => Some(crate::network::Network::Pasta(
					crate::network::pasta::Network::reclaim(fd),
				)),
				Network::Veth { .. } => {
					let reservation = detached
						.reservation
						.and_then(|v| v.lock().unwrap().take())
						.ok_or_else(|| tg::error!("missing the IP reservation"))?;
					let network = reservation.reclaim(fd, arg.dns.clone())?;
					Some(crate::network::Network::Veth(network))
				},
			}
		} else {
			None
		};
		let cgroup = detached
			.cgroup
			.map(|path| Cgroup::reattach(path, &arg))
			.transpose()?;

		// Monitor the original launcher through its pidfd because it is no longer our child.
		let (kill, receiver) = tokio::sync::oneshot::channel();
		let (sender, exit) = tokio::sync::watch::channel(None);
		tokio::spawn(async move {
			let result = tokio::select! {
				result = fd.readable() => result,
				message = receiver => {
					if message.is_ok() {
						return;
					}
					pidfd_send_signal(fd.get_ref(), Signal::KILL).ok();
					fd.readable().await
				}
			};
			let status = result
				.map(|_| None)
				.map_err(|error| tg::error!(!error, "failed to wait for the sandbox launcher"));
			sender.send_replace(Some(status));
		});
		let state = State {
			accounting: tokio::sync::Mutex::new(None),
			accounting_checkpoint: Mutex::new(detached.accounting),
			activated: AtomicBool::new(false),
			arg,
			cgroup: tokio::sync::Mutex::new(cgroup),
			client,
			deadline: detached.deadline.map_or_default(Into::into),
			destroy: tokio::sync::Mutex::new(()),
			exit,
			filesystem,
			kill: Mutex::new(Some(kill)),
			launch_socket: Mutex::new(None),
			namespaces: Mutex::new(None),
			network: Mutex::new(network),
			next_process_index: AtomicU64::new(detached.next_process_index),
			pid,
			root: Mutex::new(Some(Arc::new(root))),
			stderr: None,
			stopped: AtomicBool::new(false),
			storage: Mutex::new(storage),
		};
		Ok((Self(Arc::new(state)), api, files))
	}
}

pub(super) fn listen(arg: &Arg, stdin: &UnixStream) -> tg::Result<tokio::net::UnixStream> {
	let directory = directory(&arg.path)?;
	let address = address(&directory);
	match std::fs::remove_file(&address) {
		Ok(()) => (),
		Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
		Err(error) => {
			return Err(tg::error!(
				!error,
				"failed to remove the stale control socket"
			));
		},
	}
	let listener = UnixListener::bind(&address)
		.map_err(|error| tg::error!(!error, "failed to bind the control socket"))?;
	std::fs::set_permissions(&address, std::fs::Permissions::from_mode(0o600))
		.map_err(|error| tg::error!(!error, "failed to protect the control socket"))?;
	listener
		.set_nonblocking(true)
		.map_err(|error| tg::error!(!error, "failed to configure the control socket"))?;
	let socket = stdin
		.as_fd()
		.try_clone_to_owned()
		.map_err(|error| tg::error!(!error, "failed to duplicate the launch socket"))?;
	filesystem::send(&socket, &OwnedFd::from(listener))?;
	let api = arg
		.tangram_socket
		.as_ref()
		.ok_or_else(|| tg::error!("missing the guest API listener"))?;
	filesystem::send(&socket, api)?;
	let stream = UnixStream::connect(address)
		.map_err(|error| tg::error!(!error, "failed to connect to the sandbox"))?;
	stream
		.set_nonblocking(true)
		.map_err(|error| tg::error!(!error, "failed to configure the control stream"))?;
	let stream = tokio::net::UnixStream::from_std(stream)
		.map_err(|error| tg::error!(!error, "failed to register the control stream"))?;
	Ok(stream)
}

fn directory(path: &Path) -> tg::Result<std::fs::File> {
	let directory = std::fs::File::open(path)
		.map_err(|error| tg::error!(!error, "failed to open the sandbox directory"))?;
	Ok(directory)
}

fn address(directory: &std::fs::File) -> PathBuf {
	format!("/proc/self/fd/{}/control.sock", directory.as_raw_fd()).into()
}

fn start_time(pid: u32) -> tg::Result<u64> {
	let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))
		.map_err(|error| tg::error!(!error, "failed to read the launcher status"))?;
	let time = stat
		.rsplit_once(')')
		.and_then(|(_, fields)| fields.split_whitespace().nth(19))
		.and_then(|field| field.parse().ok())
		.ok_or_else(|| tg::error!("missing the launcher start time"))?;
	Ok(time)
}
