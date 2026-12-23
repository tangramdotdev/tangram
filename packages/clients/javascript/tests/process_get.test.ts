import { strict as assert } from "node:assert";
import { test } from "node:test";
import * as tg from "../src/index.ts";
import { Client } from "../src/client.ts";
import { Body } from "../src/http.ts";

test("process get verifies the returned process ID", async () => {
	const utf8 = tg.encoding.utf8;
	tg.encoding.utf8 = {
		decode: (value) => new TextDecoder().decode(value),
		encode: (value) => new TextEncoder().encode(value),
	};
	try {
		const client = new Client();
		const id = "pcs_00081061050r3gg28a1c60t3gf20";
		const data: { id?: string } = { id };
		client.sendWithRetry = async () =>
			new tg.Response(
				200,
				{ "content-type": "application/json" },
				Body.json({ data, permissions: [] }),
			);
		assert.equal((await client.getProcess(id)).data.id, id);
		data.id = "pcs_00081061050r3gg28a1c60t3gf21";
		await assert.rejects(client.getProcess(id), /wrong id/);
		delete data.id;
		await assert.rejects(client.getProcess(id), /wrong id/);
	} finally {
		tg.encoding.utf8 = utf8;
	}
});

test("named process children roundtrip through handles", () => {
	const data: tg.Process.Data.Child = {
		cached: true,
		process: {
			name: { custom: "compile", path: "src/main.ts" },
			node: "pcs_00081061050r3gg28a1c60t3gf20",
		},
	};
	const child = tg.Process.State.childFromData(data);
	assert.deepEqual(tg.Process.State.childToData(child), data);
});
