import {
	context,
	packageTask,
	script,
	tools,
} from "../../scripts/context.tg.ts";

export const check = packageTask(
	"tests",
	"check",
	[tools.nu, tools.pythonChecks],
	() => tg.run`nu check.nu && python -m ruff check tests/python`,
);

export const format = packageTask(
	"tests",
	"format",
	tools.pythonChecks,
	() => tg.run`python -m ruff format tests/python`,
);

export const clean = async (...flags: string[]) => {
	const { args, cwd, env } = await context(".", flags, tools.nu);
	await tg.run({
		args: ["packages/tests/clean.nu", ...args],
		cwd,
		env,
		executable: "nu",
	});
};

export const databases = script("nu", "packages/tests/databases.nu", [
	tools.rust,
	tools.nu,
]);

export const test = script("nu", "packages/tests/test.nu", tools.shell);
