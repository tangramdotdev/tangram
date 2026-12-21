import { context, packageTask } from "../../scripts/context.tg.ts";

export const check = packageTask(
	"vscode",
	"check",
	(js) => tg.run`${js("tsc")} && ${js("oxlint")} extension.ts`,
);

export const format = packageTask(
	"vscode",
	"format",
	(js) => tg.run`${js("oxfmt")} --write extension.ts`,
);

export const build = async (...flags: string[]) => {
	const { args, cwd, env, js } = await context("packages/vscode", flags);
	await tg.run`${js("esbuild")} --bundle --outfile=extension.js --format=cjs --sourcemap --platform=node --external:vscode extension.ts && ${js("vsce")} package --no-dependencies --no-update-package-json --no-git-tag-version "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};
