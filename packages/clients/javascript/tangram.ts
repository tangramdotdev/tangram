import { context, packageTask, script } from "../../../scripts/context.tg.ts";

export const check = packageTask(
	"clients/javascript",
	"check",
	(js) => tg.run`${js("tsc")} --noEmit && ${js("oxlint")} build.ts src tests`,
);

export const format = packageTask(
	"clients/javascript",
	"format",
	(js) => tg.run`${js("oxfmt")} --write build.ts src tests`,
);

export const build = script("node", "build.ts", "packages/clients/javascript");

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
