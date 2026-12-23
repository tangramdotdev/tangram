import { strict as assert } from "node:assert";
import { test } from "node:test";
import * as tg from "../src/index.ts";

test("cached children retain their ancestors for blob reads", async () => {
	let client = new tg.Client();
	let gets: Array<Array<string>> = [];
	client.getObject = async (id, arg) => {
		gets.push(arg?.ancestors ?? []);
		let blob = id === "blb_root" ? "blb_branch" : "blb_leaf";
		let value = { children: [{ blob, length: 1 }] };
		return { data: { kind: "blob", value }, permissions: [] };
	};
	let reads: Array<Array<string>> = [];
	client.read = async (arg) => {
		reads.push(arg.ancestors ?? []);
		return new Uint8Array();
	};
	let root = tg.Blob.withId("blb_root");
	await root.children(client);
	let [branch] = await root.children(client);
	assert.ok(branch instanceof tg.Blob);
	let [leaf] = await branch.children(client);
	assert.ok(leaf instanceof tg.Blob);
	let wrapper = tg.Blob.withObject({ children: [{ blob: leaf, length: 1 }] });
	await wrapper.children(client);
	await leaf.read(null, client);
	await tg.Blob.withId("blb_leaf").read(null, client);
	assert.deepEqual(gets, [[], ["blb_root"]]);
	assert.deepEqual(reads, [["blb_root", "blb_branch"], []]);
});

test("graph ancestors include the branch and leaf without the file pointer", async () => {
	let client = new tg.Client();
	client.getObject = async (id, arg) => {
		if (id === "gph_root") {
			let value = { children: [{ graph: "gph_leaf", count: 1 }] };
			return { data: { kind: "graph", value }, permissions: [] };
		}
		assert.equal(id, "gph_leaf");
		assert.deepEqual(arg?.ancestors, ["gph_root"]);
		let value: tg.Graph.Data = {
			nodes: [{ kind: "file", contents: "blb_contents" }],
		};
		return { data: { kind: "graph", value }, permissions: [] };
	};
	let reads: Array<Array<string>> = [];
	client.read = async (arg) => {
		reads.push(arg.ancestors ?? []);
		return new Uint8Array();
	};
	let file = await tg.Graph.withId("gph_root").get(0, client);
	assert.ok(file instanceof tg.File);
	await file.read(null, client);
	assert.deepEqual(reads, [["gph_root", "gph_leaf"]]);
});

test("a regenerated module object sends its ancestors on the next load", async () => {
	let client = new tg.Client();
	let ancestors = ["dir_root", "gph_parent"];
	let object = tg.Object.State.withIdAndAncestors("blb_leaf", ancestors);
	client.getObject = async (id, arg) => {
		assert.equal(id, "blb_leaf");
		assert.deepEqual(arg?.ancestors, ancestors);
		return { data: { kind: "blob", value: { children: [] } }, permissions: [] };
	};
	await object.children(client);
	assert.equal(object.id, "blb_leaf");
});
