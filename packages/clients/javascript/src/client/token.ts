import * as tg from "../index.ts";
import type { Client } from "../client.ts";
import { Body, Request, percentEncode } from "../http.ts";

export namespace Token {
	export type Data = { created_at: number; id: string; principal: string };
	export type Arg = { location?: tg.Location.Arg | null };
	export type CreateArg = Arg & { principal?: string };
	export type ListArg = CreateArg & { cursor?: string; limit?: number };
	export type CreateOutput = { data: Data; token: string };
	export type GetOutput = { data: Data; location?: tg.Location | null };
	export type ListOutput = { cursor?: string; data: Array<GetOutput> };
}

export async function createToken(
	client: Client,
	arg?: Token.CreateArg,
): Promise<Token.CreateOutput> {
	let request = new Request({
		method: "POST",
		uri: "/tokens",
		headers: { accept: "application/json", "content-type": "application/json" },
		body: Body.json({ principal: arg?.principal, location: locationArg(arg) }),
	});
	let response = await client.sendWithRetry(request);
	if (response.status < 200 || response.status >= 300)
		throw tg.Error.fromData(await response.json<tg.Error.Data>());
	return await response.json<Token.CreateOutput>();
}

type Item = { data: Token.Data; location?: string | null };

function item(output: Item): Token.GetOutput {
	return {
		data: output.data,
		location: output.location
			? tg.Location.fromDataString(output.location)
			: null,
	};
}

function locationArg(arg?: Token.Arg) {
	return arg?.location ? tg.Location.Arg.toDataString(arg.location) : null;
}

export async function tryGetToken(
	client: Client,
	id: string,
	arg?: Token.Arg,
): Promise<Token.GetOutput | null> {
	let request = new Request({
		method: "GET",
		uri: `/tokens/${percentEncode(id)}`,
		headers: { accept: "application/json" },
	}).arg({ location: locationArg(arg) });
	let response = await client.sendWithRetry(request);
	if (response.status === 404) {
		response.close();
		return null;
	}
	if (response.status < 200 || response.status >= 300)
		throw tg.Error.fromData(await response.json<tg.Error.Data>());
	return item(await response.json<Item>());
}

export async function listTokens(
	client: Client,
	arg?: Token.ListArg,
): Promise<Token.ListOutput> {
	let request = new Request({
		method: "GET",
		uri: "/tokens",
		headers: { accept: "application/json" },
	}).arg({
		cursor: arg?.cursor ?? null,
		expand: true,
		limit: arg?.limit ?? null,
		location: locationArg(arg),
		principal: arg?.principal ?? null,
	});
	let response = await client.sendWithRetry(request);
	if (response.status < 200 || response.status >= 300)
		throw tg.Error.fromData(await response.json<tg.Error.Data>());
	let output = await response.json<{ cursor?: string; data: Array<Item> }>();
	return { ...output, data: output.data.map(item) };
}

export async function tryDeleteToken(
	client: Client,
	id: string,
	arg?: Token.Arg,
): Promise<boolean> {
	let request = new Request({
		method: "DELETE",
		uri: `/tokens/${percentEncode(id)}`,
	}).arg({ location: locationArg(arg) });
	let response = await client.sendWithRetry(request);
	if (
		response.status !== 404 &&
		(response.status < 200 || response.status >= 300)
	)
		throw tg.Error.fromData(await response.json<tg.Error.Data>());
	response.close();
	return response.status !== 404;
}
