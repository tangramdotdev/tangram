import { script } from "../../scripts/context.tg.ts";

export const build = script("nu", "packages/macos/scripts/build.nu");

export const check = script("nu", "packages/macos/scripts/check.nu");

export const doctor = script("nu", "packages/macos/scripts/doctor.nu");

export const install = script("nu", "packages/macos/scripts/install.nu");

export const run = script("nu", "packages/macos/scripts/run.nu");
