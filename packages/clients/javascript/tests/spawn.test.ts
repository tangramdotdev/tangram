import { strict as assert } from "node:assert";
import { test } from "node:test";
import * as tg from "../src/index.ts";

test("spawn carries paths for nested command inputs", async () => {
	let executable = tg.File.withId("fil_executable");
	let argument = tg.Directory.withId("dir_argument");
	let env = tg.File.withId("fil_env");
	let stdin = tg.Blob.withId("blb_stdin");
	tg.Object.State.applyAncestors([executable], ["dir_tools"]);
	tg.Object.State.applyAncestors([argument, env], ["dir_root", "dir_inputs"]);
	tg.Object.State.applyAncestors([stdin], ["fil_input"]);
	let arg = await tg.Process.spawnArg({
		executable,
		args: [argument],
		env: { INPUT: env },
		stdin,
	});
	assert.equal(typeof arg.command, "object");
	assert.ok(typeof arg.command !== "string" && "executable" in arg.command);
	assert.deepEqual(arg.command.ancestors, {
		fil_executable: ["dir_tools"],
		dir_argument: ["dir_root", "dir_inputs"],
		fil_env: ["dir_root", "dir_inputs"],
		blb_stdin: ["fil_input"],
	});
});

test("spawn accepts command IDs with or without ancestors", () => {
	for (let command of [
		"cmd_build",
		{ node: "cmd_build", ancestors: ["dir_root"] },
	]) {
		assert.deepEqual(tg.Process.Spawn.Arg.toJson({ command }), { command });
	}
});
