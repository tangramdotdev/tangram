import { development } from "./environment.tg.ts";
import { repositoryRoot } from "./root.tg.ts";
import { task } from "./task.tg.ts";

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

/** Run a package command from its directory and label its output in the repository log. */
export const packageTask =
	(
		name: string,
		action: "check" | "format",
		command: (js: (name: string) => string) => tg.Process.Builder<"run">,
	) =>
	async (...args: string[]) => {
		const { cwd, env, js } = await context(`packages/${name}`, args);
		await task(name, action, command(js).cwd(cwd).env(env));
	};

/** Forward all arguments to a script that handles its own bootstrap flag. */
export const script =
	(executable: string, path: string, directory = ".") =>
	async (...args: string[]) => {
		const { cwd, env } = await context(directory, args);
		await tg.run({ args: [path, ...args], cwd, env, executable });
	};
