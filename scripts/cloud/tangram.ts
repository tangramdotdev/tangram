import { context, script, tools } from "../context.tg.ts";

const buildTools = [tools.allFeatures, tools.nu];

export const databases = script("nu", "scripts/cloud/databases.nu", [
	tools.rust,
	tools.nu,
]);

export const deinit = async (...flags: string[]) => {
	const { args, cwd, env } = await context(".", flags, [tools.cargo, tools.nu]);
	await tg.run({
		args: ["scripts/cloud/deinit.nu", ...args],
		cwd,
		env,
		executable: "nu",
	});
};

export const init = script("nu", "scripts/cloud/init.nu", buildTools);

export const runner = script("nu", "scripts/cloud/runner.nu", buildTools);

export const server = script("nu", "scripts/cloud/server.nu", buildTools);
