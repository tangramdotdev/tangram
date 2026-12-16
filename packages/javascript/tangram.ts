import { context } from "../../scripts/context.tg.ts";
import { task } from "../../scripts/task.tg.ts";

export const check = async (...args: string[]) => {
	const { cwd, env } = await context("packages/javascript", args);
	await task(
		"javascript",
		"check",
		tg.run`tsc && oxlint ./src/main.ts`.cwd(cwd).env(env),
	);
};

export const format = async (...args: string[]) => {
	const { cwd, env } = await context("packages/javascript", args);
	await task(
		"javascript",
		"format",
		tg.run`oxfmt --write ./src/tangram.d.ts ./src/main.ts`.cwd(cwd).env(env),
	);
};
