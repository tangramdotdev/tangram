import { Pool as Connections, type Lease } from "./http/pool.ts";
import * as tg from "./index.ts";
import {
	Config,
	Http as HttpConfig,
	Pool as PoolConfig,
	Process as ProcessConfig,
	Retry as RetryConfig,
	compatibilityDate,
	version as defaultVersion,
} from "./config.ts";
import { coalesce } from "./http/coalesce.ts";
import { Request, Response } from "./http.ts";
import { checkin } from "./client/checkin.ts";
import { checkout } from "./client/checkout.ts";
import { postObjectBatch } from "./client/object/batch.ts";
import { getObject, tryGetObject } from "./client/object/get.ts";
import { putObject } from "./client/object/put.ts";
import { cancelProcess, tryCancelProcess } from "./client/process/cancel.ts";
import { attachProcess } from "./client/process/attach.ts";
import { getProcess, tryGetProcess } from "./client/process/get.ts";
import { putProcess } from "./client/process/put.ts";
import {
	setProcessTtySize,
	trySetProcessTtySize,
} from "./client/process/tty/put.ts";
import { signalProcess, trySignalProcess } from "./client/process/signal.ts";
import { spawnProcess, trySpawnProcess } from "./client/process/spawn.ts";
import { tryReadProcessStdio } from "./client/process/stdio/read.ts";
import {
	tryWriteProcessStdio,
	writeProcessStdio,
} from "./client/process/stdio/write.ts";
import {
	tryWaitProcessPromise,
	waitProcess,
	waitProcessPromise,
} from "./client/process/wait.ts";
import { read, tryRead, tryReadStream } from "./client/read.ts";
import { createSandbox, tryCreateSandbox } from "./client/sandbox/create.ts";
import { destroySandbox, tryDestroySandbox } from "./client/sandbox/destroy.ts";
import { getSandbox, tryGetSandbox } from "./client/sandbox/get.ts";
import { startSandbox, tryStartSandbox } from "./client/sandbox/start.ts";
import { stopSandbox, tryStopSandbox } from "./client/sandbox/stop.ts";
import { readSecret, tryReadSecret } from "./client/secret/read.ts";
import {
	type Token,
	createToken,
	listTokens,
	tryGetToken,
	tryDeleteToken,
} from "./client/token.ts";
import { write } from "./client/write.ts";

class UnavailableError extends Error {}

class RequestError {
	constructor(readonly source: unknown) {}
}

export class Client {
	readonly http: HttpConfig;
	readonly pool: PoolConfig;
	readonly process: ProcessConfig;
	readonly requestRetry: RetryConfig;
	readonly streamRetry: RetryConfig;
	readonly version: string;

	constructor(readonly options: Config = {}) {
		this.pool = PoolConfig.normalize(options.pool ?? PoolConfig.defaultValue());
		PoolConfig.validate(this.pool);
		this.http = options.http ?? HttpConfig.defaultValue();
		HttpConfig.validate(this.http);
		this.process = options.process ?? ProcessConfig.defaultValue();
		ProcessConfig.validate(this.process);
		this.requestRetry = options.requestRetry ?? RetryConfig.defaultValue();
		this.streamRetry = options.streamRetry ?? RetryConfig.defaultValue();
		RetryConfig.validate(this.requestRetry);
		RetryConfig.validate(this.streamRetry);
		this.version = options.version ?? defaultVersion;
		this.#connections = new Connections(this.pool, () => this.#createSession());
	}

	#connections: Connections;

	close(): void {
		this.#connections.clear();
	}

	arg() {
		let token = this.options.token ?? tg.process.env.TANGRAM_TOKEN;
		let url = this.options.url ?? tg.process.env.TANGRAM_URL;
		return {
			...(typeof token === "string" ? { token } : {}),
			...(typeof url === "string" ? { url } : {}),
		};
	}

	cancelProcess(
		id: tg.Process.Nonce | tg.Process.Id,
		arg: tg.Process.Cancel.Arg,
	): Promise<tg.Process.Cancel.Output> {
		return cancelProcess(this, id, arg);
	}

	tryCancelProcess(
		id: tg.Process.Nonce | tg.Process.Id,
		arg: tg.Process.Cancel.Arg,
	): Promise<tg.Process.Cancel.Output | null> {
		return tryCancelProcess(this, id, arg);
	}

	checkin(
		arg: tg.Checkin.Arg,
	): Promise<AsyncIterableIterator<tg.Progress.Event<tg.Checkin.Output>>> {
		return checkin(this, arg);
	}

	checkout(
		arg: tg.Checkout.Arg,
	): Promise<AsyncIterableIterator<tg.Progress.Event<tg.Checkout.Output>>> {
		return checkout(this, arg);
	}

	attachProcess(
		arg: tg.Process.Attach.Arg,
		input: AsyncIterable<tg.Process.Attach.ClientMessage>,
	): Promise<
		[
			tg.Process.Attach.Header,
			AsyncIterableIterator<tg.Process.Attach.ServerMessage>,
		]
	> {
		return attachProcess(this, arg, input);
	}

	getObject(
		id: tg.Object.Id,
		arg?: tg.Object.Get.Arg | null,
	): Promise<tg.Object.Get.Output> {
		return getObject(this, id, arg);
	}

	tryGetObject(
		id: tg.Object.Id,
		arg?: tg.Object.Get.Arg | null,
	): Promise<tg.Object.Get.Output | null> {
		return tryGetObject(this, id, arg);
	}

	putObject(id: tg.Object.Id, arg: tg.Object.Put.Arg): Promise<void> {
		return putObject(this, id, arg);
	}

	postObjectBatch(arg: tg.Object.Batch.Arg): Promise<void> {
		return postObjectBatch(this, arg);
	}

	getProcess(
		id: tg.Process.Id,
		arg?: tg.Process.Get.Arg | null,
	): Promise<tg.Process.Get.Output> {
		return getProcess(this, id, arg);
	}

	tryGetProcess(
		id: tg.Process.Id,
		arg?: tg.Process.Get.Arg | null,
	): Promise<tg.Process.Get.Output | null> {
		return tryGetProcess(this, id, arg);
	}

	putProcess(arg: tg.Process.Put.Arg): Promise<tg.Process.Put.Output> {
		return putProcess(this, arg);
	}

	tryReadProcessStdio(
		id: tg.Process.Nonce | tg.Process.Id,
		arg: tg.Process.Stdio.Read.Arg,
	): Promise<AsyncIterableIterator<tg.Process.Stdio.Chunk> | null> {
		return tryReadProcessStdio(this, id, arg);
	}

	setProcessTtySize(
		id: tg.Process.Nonce | tg.Process.Id,
		arg: tg.Process.Tty.Put.Arg,
	): Promise<void> {
		return setProcessTtySize(this, id, arg);
	}

	trySetProcessTtySize(
		id: tg.Process.Nonce | tg.Process.Id,
		arg: tg.Process.Tty.Put.Arg,
	): Promise<true | null> {
		return trySetProcessTtySize(this, id, arg);
	}

	signalProcess(
		id: tg.Process.Nonce | tg.Process.Id,
		arg: tg.Signal.Arg,
	): Promise<void> {
		return signalProcess(this, id, arg);
	}

	trySignalProcess(
		id: tg.Process.Nonce | tg.Process.Id,
		arg: tg.Signal.Arg,
	): Promise<true | null> {
		return trySignalProcess(this, id, arg);
	}

	spawnProcess(
		arg: tg.Process.Spawn.Arg,
	): Promise<
		AsyncIterableIterator<tg.Progress.Event<tg.Process.Spawn.Output>>
	> {
		return spawnProcess(this, arg);
	}

	trySpawnProcess(
		arg: tg.Process.Spawn.Arg,
	): Promise<
		AsyncIterableIterator<tg.Progress.Event<tg.Process.Spawn.Output | null>>
	> {
		return trySpawnProcess(this, arg);
	}

	waitProcess(
		id: tg.Process.Nonce | tg.Process.Id,
		arg: tg.Process.Wait.Arg,
	): Promise<tg.Process.Outcome> {
		return waitProcess(this, id, arg);
	}

	waitProcessPromise(
		id: tg.Process.Nonce | tg.Process.Id,
		arg: tg.Process.Wait.Arg,
	): Promise<() => Promise<tg.Process.Outcome | null>> {
		return waitProcessPromise(this, id, arg);
	}

	tryWaitProcessPromise(
		id: tg.Process.Nonce | tg.Process.Id,
		arg: tg.Process.Wait.Arg,
	): Promise<(() => Promise<tg.Process.Outcome | null>) | null> {
		return tryWaitProcessPromise(this, id, arg);
	}

	writeProcessStdio(
		id: tg.Process.Nonce | tg.Process.Id,
		arg: tg.Process.Stdio.Write.Stream.Arg,
		input: AsyncIterableIterator<tg.Process.Stdio.Chunk>,
		complete?: (chunk: tg.Process.Stdio.Chunk) => void,
	): Promise<void> {
		return writeProcessStdio(this, id, arg, input, complete);
	}

	tryWriteProcessStdio(
		id: tg.Process.Nonce | tg.Process.Id,
		arg: tg.Process.Stdio.Write.Stream.Arg,
		input: AsyncIterableIterator<tg.Process.Stdio.Chunk>,
		complete?: (chunk: tg.Process.Stdio.Chunk) => void,
	): Promise<true | null> {
		return tryWriteProcessStdio(this, id, arg, input, complete);
	}

	createSandbox(arg: tg.Sandbox.Create.Arg): Promise<tg.Sandbox.Create.Output> {
		return createSandbox(this, arg);
	}

	tryCreateSandbox(
		arg: tg.Sandbox.Create.Arg,
	): Promise<tg.Sandbox.Create.Output | null> {
		return tryCreateSandbox(this, arg);
	}

	destroySandbox(
		id: tg.Sandbox.Id,
		arg?: tg.Sandbox.Destroy.Arg | null,
	): Promise<void> {
		return destroySandbox(this, id, arg);
	}

	tryDestroySandbox(
		id: tg.Sandbox.Id,
		arg?: tg.Sandbox.Destroy.Arg | null,
	): Promise<boolean | null> {
		return tryDestroySandbox(this, id, arg);
	}

	startSandbox(
		id: tg.Sandbox.Id,
		arg?: tg.Sandbox.Start.Arg | null,
	): Promise<void> {
		return startSandbox(this, id, arg);
	}

	tryStartSandbox(
		id: tg.Sandbox.Id,
		arg?: tg.Sandbox.Start.Arg | null,
	): Promise<boolean | null> {
		return tryStartSandbox(this, id, arg);
	}

	stopSandbox(
		id: tg.Sandbox.Id,
		arg?: tg.Sandbox.Stop.Arg | null,
	): Promise<void> {
		return stopSandbox(this, id, arg);
	}

	tryStopSandbox(
		id: tg.Sandbox.Id,
		arg?: tg.Sandbox.Stop.Arg | null,
	): Promise<boolean | null> {
		return tryStopSandbox(this, id, arg);
	}

	getSandbox(
		id: tg.Sandbox.Id,
		arg?: tg.Sandbox.Get.Arg | null,
	): Promise<tg.Sandbox.Get.Output> {
		return getSandbox(this, id, arg);
	}

	tryGetSandbox(
		id: tg.Sandbox.Id,
		arg?: tg.Sandbox.Get.Arg | null,
	): Promise<tg.Sandbox.Get.Output | null> {
		return tryGetSandbox(this, id, arg);
	}

	createToken(arg?: Token.CreateArg) {
		return createToken(this, arg);
	}
	listTokens(arg?: Token.ListArg) {
		return listTokens(this, arg);
	}
	tryGetToken(id: string, arg?: Token.Arg) {
		return tryGetToken(this, id, arg);
	}
	tryDeleteToken(id: string, arg?: Token.Arg) {
		return tryDeleteToken(this, id, arg);
	}

	readSecret(
		selector: string,
		arg?: tg.Secret.Read.Arg | null,
	): Promise<tg.Secret.Read.Output> {
		return readSecret(this, selector, arg);
	}

	tryReadSecret(
		selector: string,
		arg?: tg.Secret.Read.Arg | null,
	): Promise<tg.Secret.Read.Output | null> {
		return tryReadSecret(this, selector, arg);
	}

	objectId(object: tg.Object.Data) {
		return tg.host.objectId(object);
	}

	parseValue(value: string) {
		return tg.host.parseValue(value);
	}

	read(arg: tg.Read.Arg): Promise<Uint8Array> {
		return read(this, arg);
	}

	tryRead(arg: tg.Read.Arg): Promise<Uint8Array | null> {
		return tryRead(this, arg);
	}

	tryReadStream(
		arg: tg.Read.Arg,
	): Promise<AsyncIterableIterator<tg.Read.Event> | null> {
		return tryReadStream(this, arg);
	}

	stringifyValue(value: tg.Value.Data) {
		return tg.host.stringifyValue(value);
	}

	write(
		arg: tg.Write.Arg,
		input: AsyncIterableIterator<Uint8Array>,
	): Promise<tg.Write.Output>;
	write(bytes: string | Uint8Array): Promise<tg.Blob.Id>;
	write(
		argOrBytes: tg.Write.Arg | string | Uint8Array,
		input?: AsyncIterableIterator<Uint8Array>,
	): Promise<tg.Write.Output | tg.Blob.Id> {
		return write(this, argOrBytes, input);
	}

	/** Send a request. If the server may have processed it, it is sent again only if its method is idempotent. */
	async send(request: Request): Promise<Response> {
		let idempotent = isIdempotent(request.method);
		return await this.#sendWithRetries(request, idempotent);
	}

	/** Send a request that is safe to repeat even though its method is not idempotent, which is sent again even if the server may have processed it. */
	async sendIdempotent(request: Request): Promise<Response> {
		return await this.#sendWithRetries(request, true);
	}

	/** Attempt to send a request once, for a caller that streams its body and creates it again for each attempt. */
	async sendAttempt(request: Request): Promise<Response> {
		try {
			return await this.#send(request);
		} catch (error) {
			throw error instanceof RequestError ? error.source : error;
		}
	}

	async #sendWithRetries(
		request: Request,
		idempotent: boolean,
	): Promise<Response> {
		// A body that cannot be replayed gets one attempt.
		if (request.body !== undefined && !request.body.replayable) {
			return await this.sendAttempt(request);
		}

		return await retry(
			this.requestRetry,
			() => this.sendAttempt(request),
			(error) =>
				isUnprocessedError(error) || (idempotent && isTransportError(error)),
		);
	}

	async #send(request: Request): Promise<Response> {
		let state: {
			stream: tg.Host.Http2.ClientHttp2Stream | null;
			timedOut: boolean;
		} = { stream: null, timedOut: false };
		let stopper = await tg.host.stopperOpen();
		let timeout = new Promise<never>((_, reject) => {
			tg.host.sleep(this.http.requestTimeout, stopper).then(() => {
				state.timedOut = true;
				reject(
					Object.assign(new Error("request timed out"), { code: "ETIMEDOUT" }),
				);
				state.stream?.close();
			}, reject);
		});
		try {
			let result = await Promise.race([
				this.#sendInner(request, state),
				timeout,
			]);
			if (result.status === 503) {
				let cause = await result.error().catch((error: unknown) => error);
				throw new RequestError(
					new UnavailableError("the server is unavailable", { cause }),
				);
			}
			return result;
		} finally {
			await tg.host.stopperStop(stopper);
			await tg.host.stopperClose(stopper);
		}
	}

	async #sendInner(
		request: Request,
		state: {
			stream: tg.Host.Http2.ClientHttp2Stream | null;
			timedOut: boolean;
		},
	): Promise<Response> {
		let token = this.options.token ?? tg.process.env.TANGRAM_TOKEN;
		if (token !== undefined && typeof token !== "string") {
			throw new Error("invalid TANGRAM_TOKEN");
		}
		let headers: tg.Host.Http2.Headers = {
			...request.headers.toData(),
			":method": request.method,
			":path": request.uri.toString(),
		};
		headers["x-tg-compatibility-date"] ??= compatibilityDate;
		headers["x-tg-version"] ??= this.version;
		if (
			token !== undefined &&
			request.headers.get("authorization") === undefined
		) {
			headers = {
				...headers,
				authorization: `Bearer ${token}`,
			};
		}
		let lease = await this.#connect();
		if (state.timedOut) {
			lease.release();
			throw Object.assign(new Error("request timed out"), {
				code: "ETIMEDOUT",
			});
		}
		let session = lease.value;
		try {
			let body = request.body;
			let stream = session.request(headers, {
				endStream: body === undefined,
			});
			state.stream = stream;
			let response = Response.fromStream(stream);
			if (body !== undefined) {
				(async () => {
					for await (let chunk of coalesce(
						body,
						this.http.coalescingTargetSize,
					)) {
						await new Promise<void>((resolve, reject) => {
							let finish = (error?: unknown) => {
								stream.off("close", closed);
								stream.off("error", finish);
								if (error === null || error === undefined) resolve();
								else reject(error);
							};
							let closed = () =>
								finish(
									Object.assign(
										new Error("the HTTP/2 stream closed during the request"),
										{ code: "ERR_HTTP2_STREAM_CLOSED" },
									),
								);
							stream.once("close", closed);
							stream.once("error", finish);
							try {
								stream.write(chunk, finish);
							} catch (error) {
								finish(error);
							}
						});
					}
					stream.end();
				})().catch((error) => {
					stream.destroy(
						error instanceof Error
							? error
							: new Error("failed to write the request body"),
					);
				});
			}
			return (await response).onClose(() => lease.release());
		} catch (error) {
			if (isTransportError(error)) {
				lease.discard();
			}
			lease.release();
			throw new RequestError(error);
		}
	}

	async #connect(): Promise<Lease> {
		try {
			return await this.#connections.get();
		} catch (cause) {
			let message = "failed to connect to the server";
			if (isTransportError(cause)) {
				throw new UnavailableError(message, { cause });
			}
			throw new Error(message, { cause });
		}
	}

	async #createSession() {
		let url = this.options.url ?? tg.process.env.TANGRAM_URL;
		if (typeof url !== "string") {
			throw new Error("missing TANGRAM_URL");
		}
		let http2 = this.http.http2;
		let options = {
			connectTimeout: this.http.connectTimeout,
			...(http2 !== undefined ? { http2 } : {}),
		};
		let session = tg.host.http2.connect(url, options);
		try {
			await new Promise<void>((resolve, reject) => {
				let cleanup = () => {
					session.off("connect", onConnect);
					session.off("error", onError);
				};
				let onConnect = () => {
					cleanup();
					resolve();
				};
				let onError = (error: unknown) => {
					cleanup();
					reject(error);
				};
				session.once("connect", onConnect);
				session.once("error", onError);
			});
		} catch (error) {
			session.destroy();
			throw error;
		}
		return session;
	}
}

export let client = new Client();

export async function retry<T>(
	options: RetryConfig,
	function_: () => Promise<T>,
	shouldRetry: (error: unknown) => boolean = () => true,
) {
	for (let attempt = 0; ; attempt++) {
		try {
			return await function_();
		} catch (error) {
			if (!shouldRetry(error)) throw error;
			await backoff(options, attempt, error);
		}
	}
}

/** Sleep for the exponential backoff delay with jitter that precedes the retry after the given attempt. */
export async function backoff(
	options: RetryConfig,
	attempt: number,
	error: unknown,
): Promise<void> {
	if (attempt >= options.maxRetries) throw error;
	let multiplier = 2 ** Math.min(attempt + 1, 31);
	let jitter = Math.random() * options.jitter;
	let delay = Math.min(options.backoff * multiplier + jitter, options.maxDelay);
	await tg.sleep(delay);
}

/** Determine whether an error is a transport failure or an unavailable error, which a resumable operation can retry. */
export function isTransportError(error: unknown): boolean {
	if (error instanceof UnavailableError) return true;
	if (error instanceof tg.Error) {
		let object = error.state.object;
		return (
			object?.kind === "error" &&
			tg.Error.Object.kind(object.value) === "unavailable"
		);
	}
	if (typeof error !== "object" || error === null) return false;
	// Treat an error that the HTTP/2 transport reports as a transport failure, whether or not the server processed its request.
	if ("unprocessed" in error && typeof error.unprocessed === "boolean") {
		return true;
	}
	let code = "code" in error ? error.code : undefined;
	return [
		"EAI_AGAIN",
		"ECONNABORTED",
		"ECONNREFUSED",
		"ECONNRESET",
		"EHOSTUNREACH",
		"ENETDOWN",
		"ENETUNREACH",
		"ENOENT",
		"ENOTCONN",
		"EPIPE",
		"ERR_HTTP2_ERROR",
		"ERR_HTTP2_GOAWAY_SESSION",
		"ERR_HTTP2_INVALID_SESSION",
		"ERR_HTTP2_SESSION_ERROR",
		"ERR_HTTP2_STREAM_CANCEL",
		"ERR_HTTP2_STREAM_CLOSED",
		"ERR_HTTP2_STREAM_ERROR",
		"ERR_STREAM_PREMATURE_CLOSE",
		"ETIMEDOUT",
	].includes(code as string);
}

/** Determine whether a method is idempotent, so that a request with it is safe to repeat. A delete is not, because repeating it reports that the item was not found. */
export function isIdempotent(method: string): boolean {
	return method === "GET" || method === "HEAD" || method === "PUT";
}

/** Determine whether a request failed before the server processed it, so that sending it again is safe. */
export function isUnprocessedError(error: unknown): boolean {
	if (error instanceof UnavailableError) return true;
	if (typeof error !== "object" || error === null) return false;
	if ("unprocessed" in error && typeof error.unprocessed === "boolean")
		return error.unprocessed;
	let code = "code" in error ? error.code : undefined;
	return ["ERR_HTTP2_GOAWAY_SESSION", "ERR_HTTP2_INVALID_SESSION"].includes(
		code as string,
	);
}
