import * as tg from "../../index.ts";
import { Request, percentEncode } from "../../http.ts";
import { backoff, isTransportError, type Client } from "../../client.ts";

export namespace Wait {
	export type Arg = {
		lease?: string | null;
		location?: tg.Location.Arg | null;
	};
}

export async function waitProcess(
	client: Client,
	id: tg.Process.Nonce | tg.Process.Id,
	arg: tg.Process.Wait.Arg,
): Promise<tg.Process.Outcome> {
	let promise = await waitProcessPromise(client, id, arg);
	let outcome = await promise();
	if (outcome === null) {
		throw new Error("failed to find the process, or to prove permission to it");
	}
	return outcome;
}

export async function waitProcessPromise(
	client: Client,
	id: tg.Process.Nonce | tg.Process.Id,
	arg: tg.Process.Wait.Arg,
): Promise<() => Promise<tg.Process.Outcome | null>> {
	let promise = await tryWaitProcessPromise(client, id, arg);
	if (promise === null) {
		throw new Error("failed to find the process, or to prove permission to it");
	}
	return promise;
}

export async function tryWaitProcessPromise(
	client: Client,
	id: tg.Process.Nonce | tg.Process.Id,
	arg: tg.Process.Wait.Arg,
): Promise<(() => Promise<tg.Process.Outcome | null>) | null> {
	return async () => {
		return await waitProcessLoop(client, id, arg);
	};
}

async function waitProcessLoop(
	client: Client,
	id: tg.Process.Nonce | tg.Process.Id,
	arg: tg.Process.Wait.Arg,
): Promise<tg.Process.Outcome | null> {
	// Wait again after an end without an outcome, or after an early end with backoff.
	let attempt = 0;
	while (true) {
		let { error, outcome } = await waitProcessOnce(client, id, arg);
		if (error === undefined) {
			if (outcome !== null) {
				return outcome;
			}
			continue;
		}
		await backoff(client.streamRetry, attempt, error);
		attempt += 1;
	}
}

async function waitProcessOnce(
	client: Client,
	id: tg.Process.Nonce | tg.Process.Id,
	arg: tg.Process.Wait.Arg,
): Promise<{ error?: unknown; outcome: tg.Process.Outcome | null }> {
	let method = "POST";
	let uri = `/processes/${percentEncode(id)}/wait`;
	let headers = {
		accept: "text/event-stream",
	};
	let request = new Request({
		method,
		uri,
		headers,
	}).arg({
		...arg,
		location:
			arg.location === undefined || arg.location === null
				? null
				: tg.Location.Arg.toDataString(arg.location),
	});
	let response = await client.sendIdempotent(request);
	if (response.status === 404) {
		response.close();
		throw new Error("failed to find the process, or to prove permission to it");
	} else if (response.status < 200 || response.status >= 300) {
		throw await response.error();
	}
	// Read the events, returning the error that interrupted the stream if it has no end event.
	let outcome: tg.Process.Outcome | null = null;
	let events = response.sse()[Symbol.asyncIterator]();
	while (true) {
		let next;
		try {
			next = await events.next();
		} catch (error) {
			if (isTransportError(error)) {
				return { error, outcome: null };
			}
			throw error;
		}
		if (next.done) {
			let error = new Error(
				"the process wait stream ended before its end event",
			);
			return { error, outcome: null };
		}
		let event = next.value;
		if (event.event === "end") {
			return { outcome };
		} else if (event.event === "outcome") {
			let data: tg.Process.Outcome.Data = JSON.parse(event.data);
			outcome = tg.Process.Outcome.fromData(
				data,
				id.startsWith("pcs_") ? id : undefined,
			);
		} else if (event.event === "error") {
			let data = JSON.parse(event.data) as tg.Error.Data | tg.Error.Id;
			let error = tg.Error.fromData(data);
			if (isTransportError(error)) {
				return { error, outcome: null };
			}
			throw error;
		} else {
			throw new Error("invalid process wait event");
		}
	}
}
