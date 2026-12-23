import * as tg from "./index.ts";

export type Reference = tg.Reference.String;

export namespace Reference {
	export type String = string;

	export type Object<T> = {
		node: T;
		options?: tg.Reference.Options;
	};

	export type Options = {
		ancestors?: Array<tg.Object.Id>;
		get?: string | null;
		id?: tg.Object.Id | null;
		location?: tg.Location.Arg | null;
		name?: string | null;
		path?: string | null;
		source?: string | null;
		store?: tg.Artifact.Id | null;
		tag?: tg.Tag | null;
	};

	export let withoutAncestors = (reference: string): string => {
		let [prefix, ...fragment] = reference.split("#");
		let [node, query] = prefix!.split("?");
		if (!query?.includes("ancestors")) {
			return reference;
		}
		let params = query
			.split("&")
			.filter((param) => !/^ancestors(?:\[|%5B)\d+(?:\]|%5D)=/i.test(param));
		return [
			node + (params.length ? "?" + params.join("&") : ""),
			...fragment,
		].join("#");
	};

	export let toDataString = <T, U extends string>(
		value: tg.Reference.Object<T>,
		f: (node: T) => U,
	): tg.Reference.String => {
		let node = f(value.node);
		let string = encodeURI(node.toString())
			.replaceAll("?", "%3F")
			.replaceAll("#", "%23");
		let params = [];
		for (let [index, id] of (value.options?.ancestors ?? []).entries()) {
			params.push(`ancestors[${index}]=${encodeURIComponent(id)}`);
		}
		if (value.options?.get !== undefined && value.options.get !== null) {
			params.push(`get=${encodeURIComponent(value.options.get)}`);
		}
		if (value.options?.id !== undefined && value.options.id !== null) {
			params.push(`id=${encodeURIComponent(value.options.id)}`);
		}
		if (
			value.options?.location !== undefined &&
			value.options.location !== null
		) {
			let location = tg.Location.Arg.toDataString(value.options.location);
			params.push(`location=${encodeURIComponent(location)}`);
		}
		if (value.options?.name !== undefined && value.options.name !== null) {
			params.push(`name=${encodeURIComponent(value.options.name)}`);
		}
		if (value.options?.path !== undefined && value.options.path !== null) {
			params.push(`path=${encodeURIComponent(value.options.path)}`);
		}
		if (value.options?.source !== undefined && value.options.source !== null) {
			params.push(`source=${encodeURIComponent(value.options.source)}`);
		}
		if (value.options?.store !== undefined && value.options.store !== null) {
			params.push(`store=${encodeURIComponent(value.options.store)}`);
		}
		if (value.options?.tag !== undefined && value.options.tag !== null) {
			params.push(`tag=${encodeURIComponent(value.options.tag)}`);
		}

		if (params.length > 0) {
			string += "?";
			string += params.join("&");
		}
		return string;
	};

	export let fromDataString = <T extends string, U>(
		data: tg.Reference.String,
		f: (node: T) => U,
	): tg.Reference.Object<U> => {
		let [nodeString, params] = data.split("?");
		let node = f(decodeURIComponent(nodeString!) as T);
		let options: tg.Reference.Options = {};
		if (params !== undefined) {
			for (let param of params.split("&")) {
				let [key, value] = param.split("=");
				if (value === undefined) {
					throw new Error("missing value");
				}
				if (
					decodeURIComponent(key!) ===
					`ancestors[${options.ancestors?.length ?? 0}]`
				) {
					(options.ancestors ??= []).push(decodeURIComponent(value));
					continue;
				}
				switch (key) {
					case "get": {
						options.get = decodeURIComponent(value);
						break;
					}
					case "id": {
						options.id = decodeURIComponent(value);
						break;
					}
					case "location": {
						options.location = tg.Location.Arg.fromDataString(
							decodeURIComponent(value),
						);
						break;
					}
					case "name": {
						options.name = decodeURIComponent(value);
						break;
					}
					case "path": {
						options.path = decodeURIComponent(value);
						break;
					}
					case "source": {
						options.source = decodeURIComponent(value);
						break;
					}
					case "store": {
						options.store = decodeURIComponent(value);
						break;
					}
					case "tag": {
						options.tag = decodeURIComponent(value);
						break;
					}
					default: {
						throw new Error("invalid key");
					}
				}
			}
		}
		let reference: tg.Reference.Object<U> = {
			node,
			options,
		};
		return reference;
	};
}
