import { context } from "../../../scripts/context.tg.ts";
import { task } from "../../../scripts/task.tg.ts";

export const check = async (...args: string[]) => {
	const { cwd, env, js } = await context("packages/clients/javascript", args);
	await task(
		"clients/javascript",
		"check",
		tg.run`${js("tsc")} --noEmit && ${js("oxlint")} build.ts src tests`.cwd(cwd).env(env),
	);
};

export const format = async (...args: string[]) => {
	const { cwd, env, js } = await context("packages/clients/javascript", args);
	await task(
		"clients/javascript",
		"format",
		tg.run`${js("oxfmt")} --write build.ts src tests`.cwd(cwd).env(env),
	);
};

export const build = async (...args: Array<string>) => {
	const { cwd, env } = await context("packages/clients/javascript", args);
	await tg.run`node build.ts "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const test = async (...args: Array<string>) => {
	const { cwd, env } = await context("packages/clients/javascript", args);
	await tg.run`bun test tests "$@"`
		.executable("sh")
		.args(["--", ...args.filter((arg) => arg !== "--bootstrap")])
		.cwd(cwd)
		.env(env);
};
