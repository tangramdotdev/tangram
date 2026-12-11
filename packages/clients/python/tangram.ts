import { context } from "../../../scripts/context.tg.ts";
import { task } from "../../../scripts/task.tg.ts";

export const check = async () => {
	const { cwd, env } = await context("packages/clients/python");
	await task(
		"clients/python",
		"check",
		tg.run`uv run --locked --package tangram python -m ruff check . && uv run --locked --package tangram ty check src && uv run --locked --package tangram python -X pycache_prefix=../../../target/pycache -m compileall -q src`
			.cwd(cwd)
			.env(env),
	);
};

export const format = async () => {
	const { cwd, env } = await context("packages/clients/python");
	await task(
		"clients/python",
		"format",
		tg.run`uv run --locked --package tangram python -m ruff format .`
			.cwd(cwd)
			.env(env),
	);
};

export const test = async (...args: Array<string>) => {
	const { cwd, env } = await context("packages/clients/python");
	await tg.run`uv run --locked --package tangram python -X pycache_prefix=../../../target/pycache -m unittest discover -s tests "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};
