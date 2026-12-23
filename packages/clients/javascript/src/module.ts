import * as tg from "./index.ts";
import { Resolve } from "./resolve.ts";

export class Module {
	[Resolve.atomic]: null;
	kind: Module.Kind;
	referent: tg.Referent<tg.Module.Source>;

	constructor(arg: {
		kind: Module.Kind;
		referent: tg.Referent<tg.Module.Source>;
	}) {
		this[Resolve.atomic] = null;
		this.kind = arg.kind;
		this.referent = arg.referent;
	}
}

export namespace Module {
	export type Kind =
		| "interface_json"
		| "interface_python"
		| "interface_typescript"
		| "javascript"
		| "json"
		| "python"
		| "typescript"
		| "typescript_declaration"
		| "toml"
		| "yaml"
		| "object"
		| "artifact"
		| "blob"
		| "directory"
		| "file"
		| "symlink"
		| "graph"
		| "command";

	export type Source = string | tg.Graph.Edge<tg.Object>;

	export namespace Source {
		export let toDataString = (value: tg.Module.Source): string => {
			if (typeof value === "string") {
				if (value.startsWith(".") || value.startsWith("/")) {
					return value;
				} else {
					return `./${value}`;
				}
			} else {
				return tg.Graph.Edge.toDataString(value, (object) => object.id);
			}
		};
	}

	export let toData = (value: tg.Module): tg.Module.Data => {
		let referent = value.referent;
		let ancestors = tg.Module.children(value)[0]?.state.ancestors;
		if (ancestors?.length) {
			referent = {
				node: referent.node,
				options: { ...referent.options, ancestors },
			};
		}
		return {
			kind: value.kind,
			referent: tg.Referent.toDataString(
				referent,
				tg.Module.Source.toDataString,
			),
		};
	};

	export let fromData = (data: tg.Module.Data): tg.Module => {
		let module = new tg.Module({
			kind: data.kind,
			referent: tg.Referent.fromDataString(data.referent, (source) => {
				if (
					typeof source === "string" &&
					(source.startsWith(".") || source.startsWith("/"))
				) {
					return source;
				} else {
					return tg.Graph.Edge.fromDataString(source, tg.Object.withId);
				}
			}),
		});
		tg.Object.State.applyAncestors(
			tg.Module.children(module),
			module.referent.options?.ancestors,
		);
		return module;
	};

	export let toDataString = (value: tg.Module): string => {
		let string = tg.Module.toData(value).referent;
		return (
			string +
			(string.includes("?") ? "&" : "?") +
			"kind=" +
			encodeURIComponent(value.kind)
		);
	};

	export let fromDataString = (data: string): tg.Module => {
		let [node, params] = data.split("?");
		let kind: tg.Module.Kind | undefined;
		let options = [];
		for (let param of params?.split("&") ?? []) {
			if (param.startsWith("kind=")) {
				kind = decodeURIComponent(param.slice(5)) as Kind;
			} else {
				options.push(param);
			}
		}
		tg.assert(kind !== undefined && node !== undefined);
		let referent = node + (options.length ? "?" + options.join("&") : "");
		return tg.Module.fromData({ kind, referent });
	};

	export let children = (value: Module): Array<tg.Object> => {
		let children =
			typeof value.referent.node !== "string"
				? tg.Graph.Edge.children(value.referent.node)
				: [];
		return children;
	};

	export type Data = {
		kind: Module.Kind;
		referent: string;
	};

	export namespace Data {
		export let children = (data: tg.Module.Data): Array<tg.Object.Id> => {
			let source = tg.Referent.fromDataString(
				data.referent,
				(node) => node,
			).node;
			let children =
				typeof source === "string" &&
				(source.startsWith(".") || source.startsWith("/"))
					? []
					: tg.Graph.Data.Edge.children(source);
			return children;
		};

		export let withoutLocation = (data: tg.Module.Data): tg.Module.Data => {
			let referent = tg.Referent.fromDataString(
				data.referent,
				(source) => source,
			);
			return {
				...data,
				referent: tg.Referent.toDataString(
					tg.Referent.withoutLocation(referent),
					(source) => source,
				),
			};
		};
	}

	export type Location = {
		module: tg.Module;
		range: tg.Range;
	};

	export namespace Location {
		export type Data = {
			module: tg.Module.Data;
			range: tg.Range;
		};

		export let toData = (
			value: tg.Module.Location,
		): tg.Module.Location.Data => {
			return {
				module: tg.Module.toData(value.module),
				range: value.range,
			};
		};

		export let fromData = (
			data: tg.Module.Location.Data,
		): tg.Module.Location => {
			return {
				module: tg.Module.fromData(data.module),
				range: data.range,
			};
		};

		export let children = (value: tg.Module.Location): Array<tg.Object> => {
			return tg.Module.children(value.module);
		};

		export namespace Data {
			export let children = (
				data: tg.Module.Location.Data,
			): Array<tg.Object.Id> => {
				return tg.Module.Data.children(data.module);
			};

			export let withoutLocation = (
				data: tg.Module.Location.Data,
			): tg.Module.Location.Data => {
				return {
					...data,
					module: tg.Module.Data.withoutLocation(data.module),
				};
			};
		}
	}
}
