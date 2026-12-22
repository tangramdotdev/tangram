import bun from "bun" with { source: "../../packages/packages/bun.tg.ts" };
import nextest from "cargo-nextest" with {
	source: "../../packages/packages/cargo-nextest.tg.ts",
};
import nodejs from "nodejs" with {
	source: "../../packages/packages/nodejs.tg.ts",
};
import nushell from "nushell" with {
	source: "../../packages/packages/nushell.tg.ts",
};
import python from "python" with { source: "../../packages/packages/python" };
import rust from "rust" with { source: "../../packages/packages/rust" };
import * as std from "std" with { source: "../../packages/packages/std" };
import uv from "uv" with { source: "../../packages/packages/uv" };

import { development, workspaceTools } from "./environment.tg.ts";
import { repositoryRoot } from "./root.tg.ts";
import { task } from "./task.tg.ts";

type Tool = (bootstrap: boolean) => Promise<std.env.EnvObject>;
type Tools = Tool | Tool[];

/** Resolve each tool at most once in a command, even when several packages request it. */
const managed = (build: () => Promise<std.env.EnvObject>): Tool => {
	let env: Promise<std.env.EnvObject> | undefined;
	return async (bootstrap) => (bootstrap ? {} : (env ??= build()));
};

/** TypeScript resolves dependencies relative to the source files, so install the locked workspaces beside them. */
const javascriptTools = async () => {
	const cwd = await repositoryRoot();
	const runtime = await bun();
	await tg.run({
		args: ["install", "--frozen-lockfile"],
		cwd,
		executable: { artifact: runtime, path: "bin/bun" },
	});
	return std.env.compose(runtime, {
		PATH: tg.Mutation.prefix(tg.path.join(cwd, "node_modules/.bin"), ":"),
	});
};

/** Install the locked Python tools and dependencies without building the native client or modifying the development virtual environment. */
const pythonTools = async (bootstrap: boolean) => {
	const cwd = await repositoryRoot();
	const directory = tg.path.join(cwd, "target/python-checks");
	await tg.run({
		args: ["sync", "--locked", "--all-packages", "--no-install-workspace"],
		cwd,
		env: { UV_PROJECT_ENVIRONMENT: directory },
		executable: bootstrap ? "uv" : { artifact: await uv(), path: "bin/uv" },
	});
	return {
		PATH: await tg.Mutation.prefix(tg.path.join(directory, "bin"), ":"),
		VIRTUAL_ENV: directory,
	};
};

let checks: ReturnType<typeof pythonTools> | undefined;

export const tools = {
	allFeatures: managed(() => workspaceTools({ allFeatures: true })),
	bun: managed(() => std.env.compose(bun())),
	cargo: managed(() => std.env.compose(rust({ proxy: false }))),
	javascript: managed(javascriptTools),
	nextest: managed(() => std.env.compose(nextest())),
	node: managed(() => std.env.compose(nodejs())),
	nu: managed(() => std.env.compose(nushell())),
	python: managed(() => std.env.compose(python())),
	pythonChecks: (bootstrap: boolean) => (checks ??= pythonTools(bootstrap)),
	rust: managed(() => std.env.compose(rust(), { TGRUSTC_PASSTHROUGH: "1" })),
	shell: managed(development),
	uv: managed(() => std.env.compose(uv())),
	workspace: managed(workspaceTools),
};

export const context = async (
	directory: string,
	args: string[],
	tools: Tools,
) => {
	const cwd = tg.path.join(await repositoryRoot(), directory);
	const bootstrap = args.includes("--bootstrap");
	const env = await (Array.isArray(tools)
		? std.env.compose(...tools.map((tool) => tool(bootstrap)))
		: tools(bootstrap));
	return { cwd, env, args: args.filter((arg) => arg !== "--bootstrap") };
};

/** Run a package command from its directory and label its output in the repository log. */
export const packageTask =
	(
		name: string,
		action: "check" | "format",
		tools: Tools,
		command: () => tg.Process.Builder<"run">,
	) =>
	async (...args: string[]) => {
		const { cwd, env } = await context(`packages/${name}`, args, tools);
		await task(name, action, command().cwd(cwd).env(env));
	};

/** Forward all arguments to a script that handles its own bootstrap flag. */
export const script =
	(executable: string, path: string, tools: Tools, directory = ".") =>
	async (...args: string[]) => {
		const { cwd, env } = await context(directory, args, tools);
		await tg.run({ args: [path, ...args], cwd, env, executable });
	};
