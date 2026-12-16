import { context } from "../../scripts/context.tg.ts";

export const build = async (...args: Array<string>) => {
	const { cwd, env } = await context(".", args);
	await tg.run`nu packages/macos/scripts/build.nu "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const check = async (...args: Array<string>) => {
	const { cwd, env } = await context(".", args);
	await tg.run`nu packages/macos/scripts/check.nu "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const doctor = async (...args: Array<string>) => {
	const { cwd, env } = await context(".", args);
	await tg.run`nu packages/macos/scripts/doctor.nu "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const install = async (...args: Array<string>) => {
	const { cwd, env } = await context(".", args);
	await tg.run`nu packages/macos/scripts/install.nu "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const run = async (...args: Array<string>) => {
	const { cwd, env } = await context(".", args);
	await tg.run`nu packages/macos/scripts/run.nu "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};
