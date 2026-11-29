import * as tg from "../../index.ts";
import { Body, Request, percentEncode } from "../../http.ts";
import type { Client } from "../../client.ts";

export async function readSecret(
	client: Client,
	selector: string,
	arg?: tg.Secret.Read.Arg | null,
): Promise<tg.Secret.Read.Output> {
	let output = await tryReadSecret(client, selector, arg);
	if (output === null) {
		throw new Error(
			`the secret ${selector} does not exist or the principal may not read it`,
		);
	}
	return output;
}

export async function tryReadSecret(
	client: Client,
	selector: string,
	arg?: tg.Secret.Read.Arg | null,
): Promise<tg.Secret.Read.Output | null> {
	let method = "POST";
	let path = selector.split("/").map(percentEncode).join(":");
	let uri = `/secrets/${path}/read`;
	let headers = {
		accept: "application/json",
		"content-type": "application/json",
	};
	let body = Body.json(
		arg?.checksum === undefined ? {} : { checksum: arg.checksum },
	);
	let request = new Request({
		body,
		headers,
		method,
		uri,
	});
	let response = await client.sendWithRetry(request);
	if (response.status === 404) {
		response.close();
		return null;
	} else if (response.status < 200 || response.status >= 300) {
		throw tg.Error.fromData(await response.json<tg.Error.Data>());
	}
	let output = await response.json<tg.Secret.Read.Output>();
	return output;
}
