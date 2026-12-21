import bun from "bun" with { source: "../../packages/packages/bun.tg.ts" };
import dash from "dash" with { source: "../../packages/packages/dash.tg.ts" };
import * as std from "std" with { source: "../../packages/packages/std" };

import lock from "../bun.lock" with { type: "file" };
import root from "../package.json" with { type: "file" };
import client from "../packages/clients/javascript/package.json" with { type: "file" };
import runtime from "../packages/javascript/package.json" with { type: "file" };
import release from "../packages/release/package.json" with { type: "file" };
import vscode from "../packages/vscode/package.json" with { type: "file" };

/** The workspaces and versions for Bun to install. */
export const manifests = tg.directory({
	"bun.lock": lock,
	"package.json": root,
	"packages/clients/javascript/package.json": client,
	"packages/javascript/package.json": runtime,
	"packages/release/package.json": release,
	"packages/vscode/package.json": vscode,
});

/** Make the workspace binaries available without loading the Rust toolchain. */
export const nodeEnv = async (host = std.triple.host()) => {
	const modules = await nodeModules(host);
	return {
		NODE_PATH: await tg`${modules}/node_modules`,
		PATH: await tg.Mutation.prefix(tg`${modules}/node_modules/.bin`, ":"),
	};
};

export const nodeModules = async (host = std.triple.host()) => {
	const output = await std.build`
		cp -R ${manifests}/. ${tg.output}
		chmod -R u+w ${tg.output}
		cd ${tg.output}
		bun install --frozen-lockfile --linker=hoisted
	`
		.checksum("sha256:any")
		.network(true)
		.env(bunEnvArg(host))
		.then(tg.Directory.expect);

	// Wrap the shebang scripts in node_modules/.bin as native executables with explicit interpreters so they do not need /usr/bin/env in the sandbox.
	const bunBin = await bun({ host })
		.then((d) => d.get("bin/bun"))
		.then(tg.File.expect);
	const dashBin = await dash({ host })
		.then((d) => d.get("bin/dash"))
		.then(tg.File.expect);
	const interpreters = { node: bunBin, sh: dashBin, bash: dashBin };
	const binDir = await output
		.get("node_modules/.bin")
		.then(tg.Directory.expect);
	const wrappers = await wrapShebangs(binDir, output, host, interpreters);
	// Provide `node` (bun) in .bin since many scripts use #!/usr/bin/env node.
	return tg.directory(output, {
		"node_modules/.bin": { ...wrappers, node: bunBin },
	});
};

const wrapShebangs = async (
	binDir: tg.Directory,
	root: tg.Directory,
	host: string,
	interpreters: Record<string, tg.File>,
) => {
	const entries: Record<string, tg.File> = {};
	for await (const [name] of binDir) {
		const path = `node_modules/.bin/${name}`;
		const file = await root.tryGet(path);
		if (!(file instanceof tg.File) || !(await file.executable)) continue;

		const metadata = await std.file.tryExecutableMetadata(file);
		if (metadata?.format !== "shebang") continue;

		// An env shebang names the interpreter in its first argument.
		const program =
			metadata.interpreter === "/usr/bin/env"
				? tg.encoding.utf8
						.decode(await file.read({ length: 128 }))
						.split("\n", 1)[0]
						?.match(/^#!\s*\S+\s+(\S+)/)?.[1]
				: metadata.interpreter.split("/").pop();
		const interpreter = program && interpreters[program];
		if (!interpreter) continue;

		// Keep the package directory so that the script can resolve its imports.
		entries[name] = await std.wrap({
			executable: tg.symlink({ artifact: root, path }),
			interpreter,
			host,
		});
	}
	return entries;
};

export const bunEnvArg = (host = std.triple.host()) => {
	const bunArtifact = bun({ host });
	return std.env.arg(
		bunArtifact,
		tg.directory({ "bin/node": tg.symlink(tg`${bunArtifact}/bin/bun`) }),
	);
};
