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
		reads.push(typeof arg.blob === "string" ? [] : (arg.blob.ancestors ?? []));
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
		reads.push(typeof arg.blob === "string" ? [] : (arg.blob.ancestors ?? []));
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

test("module paths survive URI conversion without changing stored identity", () => {
	let id = "fil_leaf";
	let referent =
		id + "?ancestors[0]=dir_root&ancestors[1]=gph_parent&path=leaf.ts";
	let module = tg.Module.fromData({ kind: "typescript", referent });
	assert.deepEqual(tg.Module.children(module)[0]!.state.ancestors, [
		"dir_root",
		"gph_parent",
	]);
	assert.equal(tg.Module.toData(module).referent, referent);
	assert.equal(
		tg.Module.Data.withoutLocation(tg.Module.toData(module)).referent,
		id + "?path=leaf.ts",
	);
	let reference = tg.Reference.fromDataString(referent, (node) => node);
	assert.equal(
		tg.Reference.toDataString(reference, (node) => node),
		referent,
	);
	assert.equal(tg.Reference.withoutAncestors(referent), id + "?path=leaf.ts");
});

test("module paths escape literal URI delimiters and percent signs", () => {
	let path = "./a%20?b#c.ts";
	let encoded = "./a%2520%3Fb%23c.ts";
	let module = new tg.Module({ kind: "typescript", referent: { node: path } });
	assert.equal(tg.Module.toData(module).referent, encoded);
	assert.equal(
		tg.Module.fromDataString(tg.Module.toDataString(module)).referent.node,
		path,
	);
	assert.equal(
		tg.Reference.toDataString({ node: path }, (node) => node),
		encoded,
	);
	assert.equal(tg.Reference.fromDataString(encoded, (node) => node).node, path);
});

test("normalizing dependency paths rejects conflicting targets", () => {
	let reference = "pkg?ancestors[0]=dir_root#build";
	let key = "pkg#build";
	let normalize = (target: string | null) =>
		tg.Graph.Data.File.withoutLocation({
			dependencies: {
				[reference]: "fil_file?ancestors[0]=dir_root",
				[key]: target,
			},
		});
	assert.deepEqual(normalize("fil_file").dependencies, { [key]: "fil_file" });
	assert.throws(() => normalize("fil_other"), /conflicting dependencies/);
	assert.throws(() => normalize(null), /conflicting dependencies/);
});

test("file and graph handles normalize dependency keys and keep target paths", async () => {
	let target = tg.File.withId("fil_target");
	tg.Object.State.applyAncestors([target], ["dir_target"]);
	let dependency = {
		node: target,
		options: { ancestors: ["dir_target"], path: "input.ts" },
	};
	let reference = "pkg?ancestors[0]=dir_root#build";
	let node: tg.Graph.FileNode = {
		kind: "file",
		contents: tg.Blob.withId("blb_content"),
		dependencies: { [reference]: dependency },
		executable: false,
		module: null,
	};
	let graph = tg.Graph.withObject({ nodes: [node] });
	let file = await graph.get(0);
	assert.ok(file instanceof tg.File);
	for (let handle of [tg.File.withObject(node), file]) {
		let dependencies = await handle.dependencies;
		assert.deepEqual(Object.keys(dependencies), ["pkg#build"]);
		assert.equal(dependencies["pkg#build"]?.node, target);
		assert.deepEqual(dependencies["pkg#build"]?.options, dependency.options);
		assert.deepEqual(target.state.ancestors, ["dir_target"]);
	}
	let conflict = {
		...node,
		dependencies: { ...node.dependencies, "pkg#build": null },
	};
	assert.throws(() => tg.File.withObject(conflict), /conflicting dependencies/);
	assert.throws(
		() => tg.Graph.withObject({ nodes: [conflict] }),
		/conflicting dependencies/,
	);
});
