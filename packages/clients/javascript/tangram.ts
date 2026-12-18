import { context } from "../../../scripts/context.tg.ts";
import { task } from "../../../scripts/task.tg.ts";

export const check = async (...args: string[]) => {
	const { cwd, env, js } = await context("packages/clients/javascript", args);
	await task(
		"clients/javascript",
		"check",
		tg.run`${js("tsc")} --noEmit && ${js("oxlint")} build.ts src tests`
			.cwd(cwd)
			.env(env),
	);
};

export const format = async (...args: string[]) => {
	const { cwd, env, js } = await context("packages/clients/javascript", args);
	await task(
		"clients/javascript",
		"format",
		tg.run`${js("oxfmt")} --write build.ts src tests`.cwd(cwd).env(env),
	);
};

export const build = async (...args: string[]) => {
	const { cwd, env } = await context("packages/clients/javascript", args);
	await tg.run({ args: ["build.ts", ...args], cwd, env, executable: "node" });
};

export const test = async (...flags: string[]) => {
	const { args, cwd, env } = await context(
		"packages/clients/javascript",
		flags,
	);
	await tg.run({
		args: ["test", "tests", ...args],
		cwd,
		env,
		executable: "bun",
	});
};
