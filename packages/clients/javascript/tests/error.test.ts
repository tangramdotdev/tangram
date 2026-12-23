import { strict as assert } from "node:assert";
import { test } from "node:test";
import * as tg from "../src/index.ts";

test("error sources preserve names and nested messages", () => {
	let data: tg.Error.Data = {
		source: {
			name: { custom: "compile", path: "src/main.ts" },
			node: { message: "failed" },
		},
	};
	let object = tg.Error.Object.fromData(data);
	assert.deepEqual(tg.Error.Object.toData(object), data);
	assert.deepEqual(tg.Error.Data.withoutLocation(data), data);
});
