import { context, packageTask, script } from "../../scripts/context.tg.ts";

/** Release Tangram with `packages/release/src/release.ts`. Run `tg run .#release -- --help` for the arguments. */
const release = script("bun", "packages/release/src/release.ts");

export default release;

export const check = packageTask(
	"release",
	"check",
	(js) => tg.run`${js("tsc")} && ${js("oxlint")} src`,
);

export const format = packageTask(
	"release",
	"format",
	(js) => tg.run`${js("oxfmt")} --write src`,
);

/** Download the release's signing keys from the private key bucket with the authenticated cf CLI, and create or update their local Tangram secrets, which signing reads. */
export const keys = async (...args: string[]) => {
	const { cwd, env } = await context(".", args);
	await tg.run`bun packages/release/src/release.ts keys`.cwd(cwd).env(env);
};

/** Smoke test the packaged release targets. Run `tg run ./packages/release#smoke -- --help` for the arguments. */
export const smoke = (...args: string[]) => release("smoke", ...args);
