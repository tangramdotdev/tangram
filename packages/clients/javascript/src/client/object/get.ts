import * as tg from "../../index.ts";
import { Request, percentEncode } from "../../http.ts";
import type { Client } from "../../client.ts";

export async function getObject(
	client: Client,
	id: tg.Object.Id,
	arg?: tg.Object.Get.Arg | null,
): Promise<tg.Object.Get.Output> {
	let output = await tryGetObject(client, id, arg);
	if (output === null) {
		throw await tg.error`failed to find the object, or to prove permission to it`.values(
			{ id },
		);
	}
	return output;
}

export async function tryGetObject(
	client: Client,
	id: tg.Object.Id,
	arg?: tg.Object.Get.Arg | null,
): Promise<tg.Object.Get.Output | null> {
	let method = "GET";
	let uri = `/objects/${percentEncode(id)}`;
	let headers = {
		accept: "application/json",
	};
	let request = new Request({
		method,
		uri,
		headers,
	}).arg({
		ancestors: arg?.ancestors ?? [],
		location:
			arg?.location === undefined || arg.location === null
				? null
				: tg.Location.Arg.toDataString(arg.location),
		metadata: arg?.metadata ?? false,
	});
	let response = await client.sendWithRetry(request);
	if (response.status === 404) {
		response.close();
		return null;
	} else if (response.status < 200 || response.status >= 300) {
		throw await response.error();
	}
	let output = await response.json<tg.Object.Get.Output>();
	return output;
}
