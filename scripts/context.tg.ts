import { development } from "./environment.tg.ts";
import { repositoryRoot } from "./root.tg.ts";

/** Resolve the tools once for all of the tasks in this invocation. */
let tools: ReturnType<typeof development> | undefined;

export const environment = (bootstrap: boolean) =>
	bootstrap ? {} : (tools ??= development());

export const context = async (directory = ".", args: string[] = []) => {
	const cwd = tg.path.join(await repositoryRoot(), directory);
	const bootstrap = args.includes("--bootstrap");
	const env = await environment(bootstrap);
	// Bun resolves the workspace's executables without changing the caller's PATH.
	const js = (name: string) => (bootstrap ? `bun run ${name}` : name);
	return { cwd, env, js, args: args.filter((arg) => arg !== "--bootstrap") };
};

/** Pass the original arguments to Nushell scripts that handle bootstrap themselves. */
export const nu = async (script: string, args: string[]) => {
	const { cwd, env } = await context(".", args);
	await tg.run({ args: [script, ...args], cwd, env, executable: "nu" });
};
