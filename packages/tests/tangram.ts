import { context, nu } from "../../scripts/context.tg.ts";
import { task } from "../../scripts/task.tg.ts";

export const check = async (...args: string[]) => {
	const { cwd, env } = await context("packages/tests", args);
	await task(
		"tests",
		"check",
		tg.run`nu check.nu && uv run --locked --package tangram python -m ruff check tests/python`
			.cwd(cwd)
			.env(env),
	);
};

export const format = async (...args: string[]) => {
	const { cwd, env } = await context("packages/tests", args);
	await task(
		"tests",
		"format",
		tg.run`uv run --locked --package tangram python -m ruff format tests/python`
			.cwd(cwd)
			.env(env),
	);
};

export const clean = async (...flags: string[]) => {
	const { args, cwd, env } = await context(".", flags);
	await tg.run({
		args: ["packages/tests/clean.nu", ...args],
		cwd,
		env,
		executable: "nu",
	});
};

export const databases = (...args: string[]) =>
	nu("packages/tests/databases.nu", args);

export const test = (...args: string[]) => nu("packages/tests/test.nu", args);
