import { nu } from "../../scripts/context.tg.ts";

export const build = (...args: string[]) =>
	nu("packages/macos/scripts/build.nu", args);

export const check = (...args: string[]) =>
	nu("packages/macos/scripts/check.nu", args);

export const doctor = (...args: string[]) =>
	nu("packages/macos/scripts/doctor.nu", args);

export const install = (...args: string[]) =>
	nu("packages/macos/scripts/install.nu", args);

export const run = (...args: string[]) =>
	nu("packages/macos/scripts/run.nu", args);
