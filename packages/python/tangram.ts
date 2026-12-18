import { context } from "../../scripts/context.tg.ts";
import { task } from "../../scripts/task.tg.ts";

export const check = async (...args: string[]) => {
	const { cwd, env } = await context("packages/python", args);
	await task(
		"python",
		"check",
		tg.run`uv run --locked python -m ruff check . src && uv run --locked ty check src && uv run --locked python -X pycache_prefix=../../target/pycache -m compileall -q src`
			.cwd(cwd)
			.env(env),
	);
};

export const format = async (...args: string[]) => {
	const { cwd, env } = await context("packages/python", args);
	await task(
		"python",
		"format",
		tg.run`uv run --locked python -m ruff format .`.cwd(cwd).env(env),
	);
};
