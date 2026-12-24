import * as tg from "../../index.ts";
import { Body, Request } from "../../http.ts";
import type { Client } from "../../client.ts";

export namespace Put {
	export type Arg = {
		children?: Array<tg.Process.Data.Child> | null;
		data: tg.Process.Data;
		location?: tg.Location.Arg | null;
		public?: boolean;
	};

	export type Output = {};
}

export async function putProcess(
	client: Client,
	arg: Put.Arg,
): Promise<Put.Output> {
	let method = "PUT";
	let uri = "/processes";
	let headers = {
		accept: "application/json",
		"content-type": "application/json",
	};
	let body = Body.json({
		...arg,
		location:
			arg.location === undefined || arg.location === null
				? null
				: tg.Location.Arg.toDataString(arg.location),
	});
	let request = new Request({
		body,
		method,
		uri,
		headers,
	});
	let response = await client.sendWithRetry(request);
	if (response.status < 200 || response.status >= 300) {
		throw tg.Error.fromData(await response.json<tg.Error.Data>());
	}
	return await response.json<Put.Output>();
}
