import { strict as assert } from "node:assert";
import { test } from "node:test";
import * as tg from "../src/index.ts";
import { Checkout } from "../src/client/checkout.ts";

const source = { path: "/source", options: {}, updates: [] };
const artifact = { node: "fil_a", options: { id: "dir_b", path: "file" } };
const nodes = [artifact, { node: "dir_b" }];
const log = { kind: "log", value: { message: "working" } } as const;

async function* events<T>(...values: Array<tg.Progress.Event<T>>) {
	yield* values;
}

test("checkin returns the full referent and checkout returns the paths in order", async () => {
	const client = new tg.Client();
	client.checkin = async (arg) => {
		assert.deepEqual(arg, source);
		return events(log, { kind: "output", value: { artifact } });
	};
	assert.deepEqual(await tg.checkin(source, client), { artifact });

	const paths = ["/a", "/b"];
	client.checkout = async (arg) => {
		assert.deepEqual(arg, { nodes });
		return events(log, { kind: "output", value: { paths } });
	};
	assert.deepEqual(await tg.checkout({ nodes }, client), paths);
});

test("checkin and checkout require a final output event", async () => {
	const client = new tg.Client();
	client.checkin = async () => events();
	client.checkout = async () =>
		events({ kind: "output", value: { paths: [] } }, log);
	await assert.rejects(
		tg.checkin(source, client),
		/stream ended without output/,
	);
	await assert.rejects(
		tg.checkout({ nodes }, client),
		/stream ended without output/,
	);
});

test("checkout propagates stream errors even after an output", async () => {
	const client = new tg.Client();
	async function* fail() {
		yield { kind: "output" as const, value: { paths: [] } };
		throw new Error("checkout failed");
	}
	client.checkout = async () => fail();
	await assert.rejects(tg.checkout({ nodes }, client), /checkout failed/);
});

test("checkout omits absent paths and extensions and preserves an explicit null lock", () => {
	assert.deepEqual(
		Checkout.Arg.toJson({ nodes, extension: null, path: null, lock: null }),
		{ nodes: ["fil_a?id=dir_b&path=file", "dir_b"], lock: null },
	);
});
