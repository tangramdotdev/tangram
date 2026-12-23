import * as tg from "../index.ts";
import { Body, Request } from "../http.ts";
import type { Client } from "../client.ts";

export namespace Checkin {
	export type Arg = {
		options: Checkin.Options;
		path: string;
		updates: Array<string>;
	};

	export namespace Arg {
		export let toJson = (arg: tg.Checkin.Arg): unknown => {
			let options: { [key: string]: unknown } = {};
			if (
				arg.options.checkoutPointers !== undefined &&
				!arg.options.checkoutPointers
			) {
				options.checkout_pointers = arg.options.checkoutPointers;
			}
			if (arg.options.destructive) {
				options.destructive = arg.options.destructive;
			}
			if (arg.options.deterministic) {
				options.deterministic = arg.options.deterministic;
			}
			if (arg.options.ignore !== undefined && !arg.options.ignore) {
				options.ignore = arg.options.ignore;
			}
			if (arg.options.lock !== undefined) {
				if (arg.options.lock === null) {
					options.lock = null;
				} else if (arg.options.lock !== "auto") {
					options.lock = arg.options.lock;
				}
			}
			if (arg.options.locked) {
				options.locked = arg.options.locked;
			}
			if (arg.options.public) {
				options.public = arg.options.public;
			}
			if (arg.options.root) {
				options.root = arg.options.root;
			}
			if (arg.options.solve !== undefined && !arg.options.solve) {
				options.solve = arg.options.solve;
			}
			if (
				option(arg.options, "sourceDependencies", "localDependencies") === false
			) {
				options.source_dependencies = false;
			}
			let tagTimeToLive = option(
				arg.options,
				"tagTimeToLive",
				"tagTtl",
				"timeToLive",
				"ttl",
			);
			if (tagTimeToLive !== undefined) {
				options.tag_time_to_live =
					tagTimeToLive === null ? "infinite" : `${tagTimeToLive}s`;
			}
			if (arg.options.unsolvedDependencies) {
				options.unsolved_dependencies = arg.options.unsolvedDependencies;
			}
			if (arg.options.watch !== undefined && arg.options.watch !== null) {
				options.watch = arg.options.watch;
			}
			let output: { [key: string]: unknown } = {
				options,
				path: arg.path,
			};
			if (arg.updates.length > 0) {
				output.updates = arg.updates.join(",");
			}
			return output;
		};
	}

	export type Output = {
		artifact: tg.Artifact.Id;
		source: Source;
	};

	export type Source =
		| { kind: "path"; path: string }
		| { kind: "store"; id: tg.Artifact.Id; path?: string };

	export type Options = {
		checkoutPointers?: boolean;
		destructive?: boolean;
		deterministic?: boolean;
		ignore?: boolean;
		localDependencies?: boolean;
		lock?: "auto" | "attr" | "file" | null;
		locked?: boolean;
		public?: boolean;
		root?: boolean;
		solve?: boolean;
		sourceDependencies?: boolean;
		tagTimeToLive?: number | null;
		tagTtl?: number | null;
		timeToLive?: number | null;
		ttl?: number | null;
		unsolvedDependencies?: boolean;
		watch?: boolean | null;
	};
}

function option<K extends keyof Checkin.Options>(
	options: Checkin.Options,
	...names: Array<K>
): Checkin.Options[K] | undefined {
	let [first, second] = names.filter((name) => options[name] !== undefined);
	if (second !== undefined) {
		throw new Error(`${first} and ${second} may not both be set`);
	}
	return first === undefined ? undefined : options[first];
}

export async function checkin(
	client: Client,
	arg: tg.Checkin.Arg,
): Promise<AsyncIterableIterator<tg.Progress.Event<tg.Checkin.Output>>> {
	let method = "POST";
	let uri = "/checkin";
	let headers = {
		accept: "text/event-stream",
		"content-type": "application/json",
	};
	let body = Body.json(Checkin.Arg.toJson(arg));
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
	return tg.Progress.decode<tg.Checkin.Output>(response);
}
