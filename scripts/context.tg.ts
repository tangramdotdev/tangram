import { development } from "../build.tg.ts";
import { repositoryRoot } from "./root.tg.ts";

/** Resolve the tools once for all of the tasks in this invocation. */
let tools: ReturnType<typeof development> | undefined;

export const context = async (directory = ".", args: string[] = []) => {
	const cwd = tg.path.join(await repositoryRoot(), directory);
	const bootstrap =
		args.includes("--bootstrap") ||
		args.includes("--bootstrap-and-monkey-patch");
	const env = bootstrap ? {} : await (tools ??= development());
	// Bun resolves the workspace's executables without changing the caller's PATH.
	const js = (name: string) => (bootstrap ? `bun run ${name}` : name);
	return { cwd, env, js };
};
