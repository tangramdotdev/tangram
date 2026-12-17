import { context } from "../../scripts/context.tg.ts";
import { task } from "../../scripts/task.tg.ts";

/** Release Tangram with `packages/release/src/release.ts`. Run `tg run .#release -- --help` for the arguments. */
const release = async (...args: Array<string>) => {
	const { cwd, env } = await context(".", args);
	await tg.run`bun packages/release/src/release.ts "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export default release;

export const check = async (...args: string[]) => {
	const { cwd, env, js } = await context("packages/release", args);
	await task("release", "check", tg.run`${js("tsc")} && ${js("oxlint")} src`.cwd(cwd).env(env));
};

export const format = async (...args: string[]) => {
	const { cwd, env, js } = await context("packages/release", args);
	await task("release", "format", tg.run`${js("oxfmt")} --write src`.cwd(cwd).env(env));
};

/** Download the release's signing keys from the private key bucket with the authenticated cf CLI, and create or update their local Tangram secrets, which signing reads. */
export const keys = async (...args: string[]) => {
	const { cwd, env } = await context(".", args);
	await tg.run`bun packages/release/src/release.ts keys`.cwd(cwd).env(env);
};

/** Smoke test the packaged release targets. Run `tg run ./packages/release#smoke -- --help` for the arguments. */
export const smoke = async (...args: Array<string>) => {
	const { cwd, env } = await context(".", args);
	await tg.run`bun packages/release/src/release.ts smoke "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};
