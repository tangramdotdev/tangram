import { context } from "../../../scripts/context.tg.ts";
import { task } from "../../../scripts/task.tg.ts";

export const check = async (...args: string[]) => {
	const { cwd, env } = await context("packages/clients/python", args);
	await task(
		"clients/python",
		"check",
		tg.run`uv run --locked --package tangram python -m ruff check . && uv run --locked --package tangram ty check src && uv run --locked --package tangram python -X pycache_prefix=../../../target/pycache -m compileall -q src`
			.cwd(cwd)
			.env(env),
	);
};

export const format = async (...args: string[]) => {
	const { cwd, env } = await context("packages/clients/python", args);
	await task(
		"clients/python",
		"format",
		tg.run`uv run --locked --package tangram python -m ruff format .`
			.cwd(cwd)
			.env(env),
	);
};

export const test = async (...flags: string[]) => {
	const { args, cwd, env } = await context("packages/clients/python", flags);
	await tg.run({
		args: [
			"run",
			"--locked",
			"--package",
			"tangram",
			"python",
			"-X",
			"pycache_prefix=../../../target/pycache",
			"-m",
			"unittest",
			"discover",
			"-s",
			"tests",
			...args,
		],
		cwd,
		env,
		executable: "uv",
	});
};
