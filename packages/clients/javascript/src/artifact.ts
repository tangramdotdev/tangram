import * as tg from "./index.ts";

/** Check in a path and return the output with its artifact ID and source. */
export async function checkin(
	arg: tg.Checkin.Arg,
	client = tg.client,
): Promise<tg.Checkin.Output> {
	return finalOutput(await client.checkin(arg));
}

/** Check out the nodes and return their paths in order. */
export async function checkout(
	arg: tg.Checkout.Arg,
	client = tg.client,
): Promise<Array<string>> {
	let output = await finalOutput(await client.checkout(arg));
	return output.paths;
}

async function finalOutput<T>(
	stream: AsyncIterable<tg.Progress.Event<T>>,
): Promise<T> {
	let last: tg.Progress.Event<T> | undefined;
	for await (let event of stream) {
		last = event;
	}
	tg.assert(last?.kind === "output", "stream ended without output");
	return last.value;
}

/** An artifact. */
export type Artifact = tg.Directory | tg.File | tg.Symlink;

export namespace Artifact {
	/** An artifact ID. */
	export type Id = string;

	export namespace Id {
		export let is = (value: unknown): value is tg.Artifact.Id => {
			if (typeof value !== "string") {
				return false;
			}
			let prefix = value.substring(0, 3);
			return prefix === "dir" || prefix === "fil" || prefix === "sym";
		};
	}

	/** The kind of an artifact. */
	export type Kind = "directory" | "file" | "symlink";

	export type Data = tg.Directory.Data | tg.File.Data | tg.Symlink.Data;

	export namespace Data {
		export let is = (value: unknown): value is tg.Artifact.Data => {
			if (tg.Graph.Data.Pointer.is(value)) {
				return true;
			}
			if (
				typeof value !== "object" ||
				value === null ||
				value instanceof Array
			) {
				return false;
			}
			if ("children" in value) {
				return Array.isArray(value.children);
			}
			if ("entries" in value) {
				return (
					value.entries === undefined ||
					(typeof value.entries === "object" &&
						value.entries !== null &&
						!(value.entries instanceof Array))
				);
			}
			if ("contents" in value) {
				return (
					value.contents === undefined ||
					value.contents === null ||
					typeof value.contents === "string"
				);
			}
			if ("dependencies" in value) {
				return (
					value.dependencies === undefined ||
					value.dependencies === null ||
					(typeof value.dependencies === "object" &&
						value.dependencies !== null &&
						!(value.dependencies instanceof Array))
				);
			}
			if ("artifact" in value) {
				return (
					value.artifact === undefined ||
					value.artifact === null ||
					typeof value.artifact === "string" ||
					typeof value.artifact === "number" ||
					tg.Graph.Data.Pointer.is(value.artifact)
				);
			}
			if ("path" in value) {
				return (
					value.path === undefined ||
					value.path === null ||
					typeof value.path === "string"
				);
			}
			if ("executable" in value) {
				return (
					value.executable === undefined ||
					typeof value.executable === "boolean"
				);
			}
			if ("module" in value) {
				return (
					value.module === undefined ||
					value.module === null ||
					typeof value.module === "string"
				);
			}
			return globalThis.Object.keys(value).length === 0;
		};
	}

	/** Get an artifact with an ID. */
	export let withId = (id: tg.Artifact.Id): tg.Artifact => {
		tg.assert(typeof id === "string", `expected a string: ${id}`);
		let prefix = id.substring(0, 3);
		if (prefix === "dir") {
			return tg.Directory.withId(id);
		} else if (prefix === "fil") {
			return tg.File.withId(id);
		} else if (prefix === "sym") {
			return tg.Symlink.withId(id);
		} else {
			throw new Error(`invalid artifact id: ${id}`);
		}
	};

	export let withPointer = (pointer: tg.Graph.Pointer): tg.Artifact => {
		switch (pointer.kind) {
			case "directory":
				return tg.Directory.withPointer(pointer);
			case "file":
				return tg.File.withPointer(pointer);
			case "symlink":
				return tg.Symlink.withPointer(pointer);
			default:
				throw new Error(`invalid artifact kind`);
		}
	};

	/** Check if a value is a `tg.Artifact`. */
	export let is = (value: unknown): value is tg.Artifact => {
		return (
			value instanceof tg.Directory ||
			value instanceof tg.File ||
			value instanceof tg.Symlink
		);
	};

	/** Expect that a value is a `tg.Artifact`. */
	export let expect = (value: unknown): tg.Artifact => {
		tg.assert(is(value));
		return value;
	};

	/** Assert that a value is a `tg.Artifact`. */
	export let assert = (value: unknown): asserts value is tg.Artifact => {
		tg.assert(is(value));
	};
}
