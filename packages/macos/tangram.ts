import { script, tools } from "../../scripts/context.tg.ts";

const buildTools = [tools.workspace, tools.nu];

export const build = script(
	"nu",
	"packages/macos/scripts/build.nu",
	buildTools,
);

export const check = script(
	"nu",
	"packages/macos/scripts/check.nu",
	buildTools,
);

export const doctor = script("nu", "packages/macos/scripts/doctor.nu", [
	tools.cargo,
	tools.nu,
]);

export const install = script(
	"nu",
	"packages/macos/scripts/install.nu",
	buildTools,
);

export const run = script("nu", "packages/macos/scripts/run.nu", buildTools);
