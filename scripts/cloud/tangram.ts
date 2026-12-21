import { context, script } from "../context.tg.ts";

export const databases = script("nu", "scripts/cloud/databases.nu");

export const deinit = async (...flags: string[]) => {
	const { args, cwd, env } = await context(".", flags);
	await tg.run({
		args: ["scripts/cloud/deinit.nu", ...args],
		cwd,
		env,
		executable: "nu",
	});
};

export const init = script("nu", "scripts/cloud/init.nu");

export const runner = script("nu", "scripts/cloud/runner.nu");

export const server = script("nu", "scripts/cloud/server.nu");
