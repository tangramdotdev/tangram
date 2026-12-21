import { context, packageTask, script } from "../../scripts/context.tg.ts";

export const check = packageTask(
	"tests",
	"check",
	() =>
		tg.run`nu check.nu && uv run --locked --package tangram python -m ruff check tests/python`,
);

export const format = packageTask(
	"tests",
	"format",
	() =>
		tg.run`uv run --locked --package tangram python -m ruff format tests/python`,
);

export const clean = async (...flags: string[]) => {
	const { args, cwd, env } = await context(".", flags);
	await tg.run({
		args: ["packages/tests/clean.nu", ...args],
		cwd,
		env,
		executable: "nu",
	});
};

export const databases = script("nu", "packages/tests/databases.nu");

export const test = script("nu", "packages/tests/test.nu");
