import { strict as assert } from "node:assert";
import { test } from "node:test";
import * as tg from "../src/index.ts";

const source = { path: "/source", options: {}, updates: [] };
const output: tg.Checkin.Output = {
	artifact: "fil_a",
	source: { kind: "store", id: "dir_b", path: "file" },
};
const nodes = [{ ancestors: ["dir_b"], node: "fil_a" }, "dir_b"];
const log = { kind: "log", value: { message: "working" } } as const;

async function* events<T>(...values: Array<tg.Progress.Event<T>>) {
	yield* values;
}

test("checkin returns the artifact with its source and checkout returns the paths in order", async () => {
	const client = new tg.Client();
	client.checkin = async (arg) => {
		assert.deepEqual(arg, source);
		return events(log, { kind: "output", value: output });
	};
	assert.deepEqual(await tg.checkin(source, client), output);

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
