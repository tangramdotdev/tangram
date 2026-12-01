import { context } from "../../scripts/context.tg.ts";
import { task } from "../../scripts/task.tg.ts";

/** Release Tangram with `packages/release/src/release.ts`. Run `tg run .#release -- --help` for the arguments. */
const release = async (...args: Array<string>) => {
	const { cwd, env } = await context();
	await tg.run`bun packages/release/src/release.ts "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export default release;

export const check = async () => {
	const { cwd, env } = await context("packages/release");
	await task(
		"release",
		"check",
		tg.run`tsc && oxlint src tests`.cwd(cwd).env(env),
	);
};

export const format = async () => {
	const { cwd, env } = await context("packages/release");
	await task(
		"release",
		"format",
		tg.run`oxfmt --write src tests`.cwd(cwd).env(env),
	);
};

/** Download the release's signing keys from the private key bucket with the authenticated cf CLI, and create or update their local Tangram secrets, which signing reads. The local server's config must set `"accounts": true`. */
export const keys = async () => {
	const { cwd, env } = await context();
	await tg.run`bun packages/release/src/release.ts keys`.cwd(cwd).env(env);
};

/** Smoke test the packaged release targets. Run `tg run ./packages/release#smoke -- --help` for the arguments. */
export const smoke = async (...args: Array<string>) => {
	const { cwd, env } = await context();
	await tg.run`bun packages/release/src/release.ts smoke "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

/** Run the release's tests, which run the release against a temporary Tangram server. Arguments are passed to `bun test`. */
export const test = async (...args: Array<string>) => {
	const { cwd, env } = await context("packages/release");
	await tg.run`bun test "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};
