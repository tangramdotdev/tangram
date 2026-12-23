import * as tg from "./index.ts";

export type Referent<T> = {
	node: T;
	options?: tg.Referent.Options;
};

export namespace Referent {
	export type Options = {
		ancestors?: Array<tg.Object.Id>;
		id?: tg.Object.Id | null;
		location?: tg.Location | null;
		name?: string | null;
		path?: string | null;
		store?: tg.Artifact.Id | null;
		tag?: tg.Tag | null;
	};

	export let toDataString = <T, U extends string>(
		value: tg.Referent<T>,
		f: (node: T) => U,
	): string => {
		let node = f(value.node);
		let string = encodeURI(node.toString())
			.replaceAll("?", "%3F")
			.replaceAll("#", "%23");
		let params = [];
		for (let [index, id] of (value.options?.ancestors ?? []).entries()) {
			params.push(`ancestors[${index}]=${encodeURIComponent(id)}`);
		}
		if (value.options?.id !== undefined && value.options.id !== null) {
			params.push(`id=${encodeURIComponent(value.options.id)}`);
		}
		if (
			value.options?.location !== undefined &&
			value.options.location !== null
		) {
			let location = tg.Location.toDataString(value.options.location);
			params.push(`location=${encodeURIComponent(location)}`);
		}
		if (value.options?.name !== undefined && value.options.name !== null) {
			params.push(`name=${encodeURIComponent(value.options.name)}`);
		}
		if (value.options?.path !== undefined && value.options.path !== null) {
			params.push(`path=${encodeURIComponent(value.options.path)}`);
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
		data: string,
		f: (node: T) => U,
	): tg.Referent<U> => {
		let [nodeString, params] = data.split("?");
		let node = f(decodeURIComponent(nodeString!) as T);
		let options: tg.Referent.Options = {};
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
					case "id": {
						options.id = decodeURIComponent(value);
						break;
					}
					case "location": {
						options.location = tg.Location.fromDataString(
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
		let referent: tg.Referent<U> = {
			node,
			options,
		};
		return referent;
	};

	export let withoutLocation = <T>(value: tg.Referent<T>): tg.Referent<T> => {
		let referent = {
			...value,
			...(value.options === undefined ? {} : { options: { ...value.options } }),
		};
		if (referent.options !== undefined) {
			delete referent.options.ancestors;
			delete referent.options.location;
		}
		return referent;
	};
}
