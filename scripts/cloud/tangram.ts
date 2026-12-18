import { context, nu } from "../context.tg.ts";

export const databases = (...args: string[]) =>
	nu("scripts/cloud/databases.nu", args);

export const deinit = async (...flags: string[]) => {
	const { args, cwd, env } = await context(".", flags);
	await tg.run({
		args: ["scripts/cloud/deinit.nu", ...args],
		cwd,
		env,
		executable: "nu",
	});
};

export const init = (...args: string[]) =>
	nu("scripts/cloud/init.nu", args);

export const runner = (...args: string[]) =>
	nu("scripts/cloud/runner.nu", args);

export const server = (...args: string[]) =>
	nu("scripts/cloud/server.nu", args);
