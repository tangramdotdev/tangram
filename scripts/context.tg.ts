import * as std from "std" with { source: "../../packages/packages/std" };
import { development } from "../build.tg.ts";
import { repositoryRoot } from "./root.tg.ts";

/** Resolve the tools once for all of the tasks in this invocation. */
let tools: Promise<std.env.EnvObject> | undefined;

export const context = async (directory = ".", args: string[] = []) => {
	const root = await repositoryRoot();
	const cwd = tg.path.join(root, directory);
	const path = [
		tg.path.join(cwd, "node_modules/.bin"),
		tg.path.join(root, "node_modules/.bin"),
	].join(":");
	const local = { PATH: await tg.Mutation.prefix(path, ":") };
	const bootstrap =
		args.includes("--bootstrap") ||
		args.includes("--bootstrap-and-monkey-patch");
	const env = bootstrap
		? local
		: await std.env.compose((tools ??= development()), local);
	return { cwd, env };
};
