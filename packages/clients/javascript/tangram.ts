import {
	context,
	packageTask,
	script,
	tools,
} from "../../../scripts/context.tg.ts";

export const check = packageTask(
	"clients/javascript",
	"check",
	tools.javascript,
	(js) => tg.run`${js("tsc")} --noEmit && ${js("oxlint")} build.ts src tests`,
);

export const format = packageTask(
	"clients/javascript",
	"format",
	tools.javascript,
	(js) => tg.run`${js("oxfmt")} --write build.ts src tests`,
);

export const build = script(
	"node",
	"build.ts",
	[tools.javascript, tools.node, tools.rust],
	"packages/clients/javascript",
);

export const test = async (...flags: string[]) => {
	const { args, cwd, env } = await context(
		"packages/clients/javascript",
		flags,
		tools.bun,
	);
	await tg.run({
		args: ["test", "tests", ...args],
		cwd,
		env,
		executable: "bun",
	});
};
