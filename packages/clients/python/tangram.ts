import { context, packageTask } from "../../../scripts/context.tg.ts";

export const check = packageTask(
	"clients/python",
	"check",
	() =>
		tg.run`uv run --locked --package tangram python -m ruff check . && uv run --locked --package tangram ty check src && uv run --locked --package tangram python -X pycache_prefix=../../../target/pycache -m compileall -q src`,
);

export const format = packageTask(
	"clients/python",
	"format",
	() => tg.run`uv run --locked --package tangram python -m ruff format .`,
);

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
