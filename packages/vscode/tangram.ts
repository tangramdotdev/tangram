import { context } from "../../scripts/context.tg.ts";
import { task } from "../../scripts/task.tg.ts";

export const check = async (...args: string[]) => {
	const { cwd, env, js } = await context("packages/vscode", args);
	await task(
		"vscode",
		"check",
		tg.run`${js("tsc")} && ${js("oxlint")} extension.ts`.cwd(cwd).env(env),
	);
};

export const format = async (...args: string[]) => {
	const { cwd, env, js } = await context("packages/vscode", args);
	await task(
		"vscode",
		"format",
		tg.run`${js("oxfmt")} --write extension.ts`.cwd(cwd).env(env),
	);
};

export const build = async (...flags: string[]) => {
	const { args, cwd, env, js } = await context("packages/vscode", flags);
	await tg.run`${js("esbuild")} --bundle --outfile=extension.js --format=cjs --sourcemap --platform=node --external:vscode extension.ts && ${js("vsce")} package --no-dependencies --no-update-package-json --no-git-tag-version "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};
