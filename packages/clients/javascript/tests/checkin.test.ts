import { strict as assert } from "node:assert";
import { test } from "node:test";
import { Checkin } from "../src/client/checkin.ts";

test("checkin preserves omitted and explicit watch preferences", () => {
	for (const watch of [undefined, null, false, true]) {
		const output = Checkin.Arg.toJson({
			options: watch === undefined ? {} : { watch },
			path: "/source",
			updates: [],
		});
		assert.deepEqual(output, {
			options: watch === undefined || watch === null ? {} : { watch },
			path: "/source",
		});
	}
});

test("checkin serializes the source dependencies option and its alias", () => {
	for (const name of ["sourceDependencies", "localDependencies"]) {
		const arg = { path: "/source", updates: [], options: { [name]: false } };
		assert.deepEqual(Checkin.Arg.toJson(arg), {
			options: { source_dependencies: false },
			path: "/source",
		});
	}
});

test("checkin lifetime aliases serialize with the canonical name", () => {
	for (let value of [0, 1.5, null]) {
		for (let name of ["tagTimeToLive", "tagTtl", "timeToLive", "ttl"]) {
			assert.deepEqual(
				Checkin.Arg.toJson({
					options: { [name]: value },
					path: "/source",
					updates: [],
				}),
				{
					options: {
						tag_time_to_live: value === null ? "infinite" : `${value}s`,
					},
					path: "/source",
				},
			);
		}
	}
});

test("checkin rejects duplicate option names", () => {
	for (let options of [
		{ localDependencies: false, sourceDependencies: true },
		{ tagTimeToLive: null, tagTtl: 0 },
		{ tagTimeToLive: 1, timeToLive: 1 },
		{ timeToLive: 1, ttl: 2 },
	]) {
		assert.throws(
			() => Checkin.Arg.toJson({ options, path: "/source", updates: [] }),
			/may not both be set/,
		);
	}
});
