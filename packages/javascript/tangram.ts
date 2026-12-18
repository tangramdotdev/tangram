import { context } from "../../scripts/context.tg.ts";
import { task } from "../../scripts/task.tg.ts";

export const check = async (...args: string[]) => {
	const { cwd, env, js } = await context("packages/javascript", args);
	await task(
		"javascript",
		"check",
		tg.run`${js("tsc")} && ${js("oxlint")} ./src/main.ts`.cwd(cwd).env(env),
	);
};

export const format = async (...args: string[]) => {
	const { cwd, env, js } = await context("packages/javascript", args);
	await task(
		"javascript",
		"format",
		tg.run`${js("oxfmt")} --write ./src/tangram.d.ts ./src/main.ts`
			.cwd(cwd)
			.env(env),
	);
};
