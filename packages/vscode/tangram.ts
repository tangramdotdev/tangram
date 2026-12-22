import { context, packageTask, tools } from "../../scripts/context.tg.ts";

export const check = packageTask(
	"vscode",
	"check",
	tools.javascript,
	() => tg.run`bun run tsc && bun run oxlint extension.ts`,
);

export const format = packageTask(
	"vscode",
	"format",
	tools.javascript,
	() => tg.run`bun run oxfmt --write extension.ts`,
);

export const build = async (...flags: string[]) => {
	const { args, cwd, env } = await context(
		"packages/vscode",
		flags,
		tools.javascript,
	);
	await tg.run`bun run esbuild --bundle --outfile=extension.js --format=cjs --sourcemap --platform=node --external:vscode extension.ts && bun run vsce package --no-dependencies --no-update-package-json --no-git-tag-version "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};
