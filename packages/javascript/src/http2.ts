type Headers = Record<string, string | number | string[]>;

type ConnectOptions = {
	connectTimeout?: number;
	http2?: Http2Config;
	port?: number;
};

type Http2Config = {
	connectionWindowSize: number;
	maxConcurrentStreams?: number;
	streamWindowSize: number;
};

type RequestOptions = {
	endStream?: boolean;
};

type SessionEvent =
	| { kind: "close" }
	| { kind: "error"; message: string; unprocessed: boolean };

type StreamEvent =
	| { kind: "close" }
	| { kind: "data"; bytes: Uint8Array }
	| { kind: "end" }
	| { kind: "error"; message: string; unprocessed: boolean }
	| { kind: "response"; headers: [string, string][] }
	| { kind: "trailers"; headers: [string, string][] };

class EventEmitter {
	#listeners = new Map<string, Set<(...args: unknown[]) => void>>();

	on(event: string, listener: (...args: unknown[]) => void) {
		let listeners = this.#listeners.get(event);
		if (listeners === undefined) {
			listeners = new Set();
			this.#listeners.set(event, listeners);
		}
		listeners.add(listener);
		return this;
	}

	once(event: string, listener: (...args: unknown[]) => void) {
		let wrapped = (...args: unknown[]) => {
			this.off(event, wrapped);
			listener(...args);
		};
		return this.on(event, wrapped);
	}

	off(event: string, listener: (...args: unknown[]) => void) {
		this.#listeners.get(event)?.delete(listener);
		return this;
	}

	emit(event: string, ...args: unknown[]) {
		let listeners = this.#listeners.get(event);
		if (listeners === undefined) {
			return false;
		}
		for (let listener of Array.from(listeners)) {
			listener(...args);
		}
		return true;
	}
}

export class ClientHttp2Session extends EventEmitter {
	#closed = false;
	#connect: Promise<void>;
	#destroyed = false;
	#emittedClose = false;
	#streams = 0;
	#token: number | null = null;

	constructor(
		readonly authority: string,
		readonly options: ConnectOptions = {},
	) {
		super();
		this.#connect = syscall(
			"http2_connect",
			authority,
			connectOptionsToSyscall(options),
		).then(
			(token) => {
				this.#token = token;
				this.#readLoop(token);
				this.emit("connect", this);
			},
			(error) => {
				this.#closed = true;
				this.#destroyed = true;
				this.emit("error", error);
				this.#emitClose();
				throw error;
			},
		);
		this.#connect.catch(() => undefined);
	}

	get closed() {
		return (
			this.#closed ||
			(this.#token !== null && syscall("http2_session_closed", this.#token))
		);
	}

	get destroyed() {
		return this.#destroyed;
	}

	request(headers: Headers, options: RequestOptions = {}) {
		if (this.closed) {
			throw sessionClosedError();
		}
		let stream = new ClientHttp2Stream(this, headers, options);
		this.#streams++;
		stream.once("close", () => {
			this.#streams--;
			if (this.#closed && this.#streams === 0) {
				this.destroy();
			}
		});
		return stream;
	}

	async close(callback?: () => void) {
		if (callback !== undefined) {
			this.once("close", callback);
		}
		if (this.#closed) {
			return;
		}
		this.#closed = true;
		if (this.#streams === 0) {
			this.destroy();
		}
	}

	destroy(error?: Error) {
		if (this.#destroyed) {
			return;
		}
		this.#destroyed = true;
		this.#closed = true;
		this.#connect
			.then(() =>
				this.#token === null
					? null
					: syscall(
							"http2_session_destroy",
							this.#token,
							error?.message ?? null,
						),
			)
			.catch(() => undefined)
			.finally(() => {
				if (error !== undefined) {
					this.emit("error", error);
				}
				this.#emitClose();
			});
	}

	async _request(headers: Headers, options: RequestOptions) {
		let token = await this.#ready();
		return syscall("http2_session_request", token, headersToEntries(headers), {
			end_stream: options.endStream ?? defaultEndStream(headers),
		});
	}

	async #readLoop(token: number) {
		let error: unknown;
		try {
			let event = (await syscall(
				"http2_session_read",
				token,
			)) as SessionEvent | null;
			if (event?.kind === "error") {
				error = Object.assign(new Error(event.message), {
					unprocessed: event.unprocessed,
				});
			}
		} catch (error_) {
			error = error_;
		}
		if (this.#destroyed) {
			return;
		}
		this.#closed = true;
		this.#destroyed = true;
		this.#token = null;
		await syscall("http2_session_close", token).catch(() => undefined);
		if (error !== undefined) {
			this.emit("error", error);
		}
		this.#emitClose();
	}

	async #ready() {
		await this.#connect;
		if (this.#token === null) {
			throw sessionClosedError();
		}
		return this.#token;
	}

	#emitClose() {
		if (this.#emittedClose) {
			return;
		}
		this.#emittedClose = true;
		this.emit("close");
	}
}

export class ClientHttp2Stream extends EventEmitter {
	#paused = false;
	#resume: (() => void) | null = null;
	#closed = false;
	#encoding: "utf8" | null = null;
	#ready: Promise<number>;
	#request: Promise<number>;
	#token: number | null = null;

	constructor(
		readonly session: ClientHttp2Session,
		headers: Headers,
		options: RequestOptions,
	) {
		super();
		this.#request = session._request(headers, options).then(
			(token) => {
				this.#token = token;
				this.#readLoop(token);
				return token;
			},
			(error) => {
				this.#closed = true;
				this.emit("error", error);
				this.emit("close");
				throw error;
			},
		);
		this.#ready = this.#request;
		this.#ready.catch(() => undefined);
	}

	write(bytes: string | Uint8Array, callback?: (error?: Error | null) => void) {
		this.#ready = this.#ready
			.then(async (token) => {
				await syscall("http2_stream_write", token, toBytes(bytes));
				callback?.();
				this.emit("drain");
				return token;
			})
			.catch((error) => {
				error = streamClosedError(error);
				callback?.(error);
				this.emit("error", error);
				throw error;
			});
		this.#ready.catch(() => undefined);
		return false;
	}

	end(bytes?: string | Uint8Array) {
		this.#ready = this.#ready
			.then(async (token) => {
				await syscall(
					"http2_stream_end",
					token,
					bytes === undefined ? null : toBytes(bytes),
				);
				return token;
			})
			.catch((error) => {
				error = streamClosedError(error);
				this.emit("error", error);
				throw error;
			});
		this.#ready.catch(() => undefined);
		return this;
	}

	close() {
		this.#close();
		return this;
	}

	destroy(error?: Error) {
		if (error !== undefined) {
			this.emit("error", error);
		}
		this.#close();
		return this;
	}

	pause() {
		this.#paused = true;
		return this;
	}
	resume() {
		this.#paused = false;
		this.#resume?.();
		this.#resume = null;
		return this;
	}

	setEncoding(encoding: "utf8" | "utf-8") {
		this.#encoding = "utf8";
		return this;
	}

	async #readLoop(token: number) {
		try {
			while (!this.#closed) {
				if (this.#paused)
					await new Promise<void>((resolve) => {
						this.#resume = resolve;
					});
				if (this.#closed) break;
				let event = (await syscall(
					"http2_stream_read",
					token,
				)) as StreamEvent | null;
				if (event === null) {
					break;
				}
				if (event.kind === "response") {
					this.emit("response", entriesToHeaders(event.headers));
				} else if (event.kind === "data") {
					this.emit(
						"data",
						this.#encoding === null
							? event.bytes
							: syscall("encoding_utf8_decode", event.bytes),
					);
				} else if (event.kind === "trailers") {
					this.emit("trailers", entriesToHeaders(event.headers));
				} else if (event.kind === "end") {
					this.emit("end");
				} else if (event.kind === "error") {
					this.emit(
						"error",
						Object.assign(new Error(event.message), {
							unprocessed: event.unprocessed,
						}),
					);
				} else if (event.kind === "close") {
					break;
				}
			}
		} catch (error) {
			this.emit("error", error);
		} finally {
			await syscall("http2_stream_close", token).catch(() => undefined);
			this.#emitClose();
		}
	}

	#close() {
		if (this.#closed) {
			return;
		}
		this.#closed = true;
		this.resume();
		this.#request
			.then((token) => syscall("http2_stream_close", token))
			.catch(() => undefined)
			.finally(() => this.emit("close"));
	}

	#emitClose() {
		if (this.#closed) {
			return;
		}
		this.#closed = true;
		this.emit("close");
	}
}

export function connect(
	authority: string | { toString(): string },
	options?: ConnectOptions | ((session: ClientHttp2Session) => void),
	listener?: (session: ClientHttp2Session) => void,
) {
	if (typeof options === "function") {
		listener = options;
		options = undefined;
	}
	let session = new ClientHttp2Session(authority.toString(), options);
	if (listener !== undefined) {
		session.once("connect", listener as (...args: unknown[]) => void);
	}
	return session;
}

export let constants = {
	HTTP2_HEADER_AUTHORITY: ":authority",
	HTTP2_HEADER_METHOD: ":method",
	HTTP2_HEADER_PATH: ":path",
	HTTP2_HEADER_SCHEME: ":scheme",
	HTTP2_HEADER_STATUS: ":status",
	HTTP2_METHOD_GET: "GET",
	HTTP2_METHOD_POST: "POST",
} as const;

export let http2 = {
	ClientHttp2Session,
	ClientHttp2Stream,
	connect,
	constants,
};

function connectOptionsToSyscall(options: ConnectOptions) {
	let http2 =
		options.http2 === undefined
			? undefined
			: {
					connection_window_size: options.http2.connectionWindowSize,
					...(options.http2.maxConcurrentStreams !== undefined
						? { max_concurrent_streams: options.http2.maxConcurrentStreams }
						: {}),
					stream_window_size: options.http2.streamWindowSize,
				};
	return {
		...(options.connectTimeout !== undefined
			? { connect_timeout: options.connectTimeout }
			: {}),
		...(http2 !== undefined ? { http2 } : {}),
		...(options.port !== undefined ? { port: options.port } : {}),
	};
}

function headersToEntries(headers: Headers) {
	let entries: [string, string][] = [];
	for (let [name, value] of Object.entries(headers)) {
		if (value === undefined) {
			continue;
		}
		name = name.toLowerCase();
		if (Array.isArray(value)) {
			for (let item of value) {
				entries.push([name, item]);
			}
		} else {
			entries.push([name, value.toString()]);
		}
	}
	return entries;
}

function entriesToHeaders(entries: [string, string][]) {
	let headers: Record<string, string | string[]> = {};
	for (let [name, value] of entries) {
		let current = headers[name];
		if (current === undefined) {
			headers[name] = value;
		} else if (Array.isArray(current)) {
			current.push(value);
		} else {
			headers[name] = [current, value];
		}
	}
	return headers;
}

function defaultEndStream(headers: Headers) {
	let method = (headers[":method"] ?? "GET").toString().toUpperCase();
	return method !== "POST" && method !== "PUT" && method !== "PATCH";
}

// Report a request on a closed session as an invalid session, as Node does, so that clients treat it as a transport error.
function sessionClosedError() {
	return Object.assign(new Error("the HTTP/2 session is closed"), {
		code: "ERR_HTTP2_INVALID_SESSION",
	});
}

// Report a failed request body write as a closed stream, as Node does, so that clients treat it as a transport error.
function streamClosedError(cause: unknown) {
	if (
		cause instanceof Error &&
		"code" in cause &&
		cause.code === "ERR_HTTP2_STREAM_CLOSED"
	) {
		return cause;
	}
	return Object.assign(
		new Error("the HTTP/2 stream is closed", { cause }),
		{ code: "ERR_HTTP2_STREAM_CLOSED" },
	);
}

function toBytes(value: string | Uint8Array) {
	return typeof value === "string"
		? syscall("encoding_utf8_encode", value)
		: value;
}
