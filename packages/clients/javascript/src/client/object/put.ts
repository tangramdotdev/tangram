import * as tg from "../../index.ts";
import { Body, Request, percentEncode } from "../../http.ts";
import type { Client } from "../../client.ts";

export async function putObject(
	client: Client,
	id: tg.Object.Id,
	arg: tg.Object.Put.Arg,
): Promise<void> {
	let method = "PUT";
	let uri = `/objects/${percentEncode(id)}`;
	let headers = {
		"content-type": "application/json",
	};
	let body = Body.json(arg.data);
	let request = new Request({
		body,
		method,
		uri,
		headers,
	}).arg({
		location:
			arg.location === undefined || arg.location === null
				? null
				: tg.Location.Arg.toDataString(arg.location),
		public: arg.public ?? false,
	});
	let response = await client.sendWithRetry(request);
	if (response.status < 200 || response.status >= 300) {
		throw tg.Error.fromData(await response.json<tg.Error.Data>());
	}
	response.close();
}
