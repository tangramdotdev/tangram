import { $ } from "bun";
import fs from "node:fs";
import path from "node:path";
import { compile } from "../packages/release/src/compile.ts";

await $`rm -rf release && mkdir release`;

const hash = (await $`python3 scripts/version.py`).text().trim();

// Compile each target with Cargo alone, or with the release's compilation, whose files replace Cargo's.
if (process.argv.includes("--bootstrap")) {
	await $`cargo build --locked --release --target aarch64-apple-darwin --target aarch64-unknown-linux-gnu --target x86_64-apple-darwin --target x86_64-unknown-linux-gnu`.env(
		{
			...process.env,
			TANGRAM_CLI_COMMIT_HASH: hash,
		},
	);
} else {
	const targets = {
		"aarch64-darwin": "aarch64-apple-darwin",
		"aarch64-linux-gnu": "aarch64-unknown-linux-gnu",
		"x86_64-darwin": "x86_64-apple-darwin",
		"x86_64-linux-gnu": "x86_64-unknown-linux-gnu",
	} as const;
	await Promise.all(
		Object.entries(targets).map(async ([target, triple]) => {
			await compile(target as keyof typeof targets, { retry: false });
			await $`mkdir -p target/${triple}/release && mv release/tangram_${target} target/${triple}/release/tangram`;
		}),
	);
	await $`rm -rf release && mkdir release`;
}

let releasePath: string;
let archiveName: string;

releasePath = "target/aarch64-apple-darwin/release";
try {
	await fs.promises.symlink("tangram", path.join(releasePath, "tg"));
	await fs.promises.writeFile(
		path.join(releasePath, "tgx"),
		"#!/bin/sh\ntg run -b $@",
	);
} catch (error) {
	if (error.code !== "EEXIST") throw error;
}
archiveName = "tangram_aarch64-darwin.tar.gz";
await $`tar -czf release/${archiveName} -C ${releasePath} tangram tg`;

releasePath = "target/aarch64-unknown-linux-gnu/release";
try {
	await fs.promises.symlink("tangram", path.join(releasePath, "tg"));
	await fs.promises.writeFile(
		path.join(releasePath, "tgx"),
		"#!/bin/sh\ntg run -b $@",
	);
} catch (error) {
	if (error.code !== "EEXIST") throw error;
}
archiveName = "tangram_aarch64-linux.tar.gz";
await $`tar -czf release/${archiveName} -C ${releasePath} tangram tg`;

releasePath = "target/x86_64-apple-darwin/release";
try {
	await fs.promises.symlink("tangram", path.join(releasePath, "tg"));
	await fs.promises.writeFile(
		path.join(releasePath, "tgx"),
		"#!/bin/sh\ntg run -b $@",
	);
} catch (error) {
	if (error.code !== "EEXIST") throw error;
}
archiveName = "tangram_x86_64-darwin.tar.gz";
await $`tar -czf release/${archiveName} -C ${releasePath} tangram tg`;

releasePath = "target/x86_64-unknown-linux-gnu/release";
try {
	await fs.promises.symlink("tangram", path.join(releasePath, "tg"));
	await fs.promises.writeFile(
		path.join(releasePath, "tgx"),
		"#!/bin/sh\ntg run -b $@",
	);
} catch (error) {
	if (error.code !== "EEXIST") throw error;
}
archiveName = "tangram_x86_64-linux.tar.gz";
await $`tar -czf release/${archiveName} -C ${releasePath} tangram tg`;

await $`gh release upload canary release/* --clobber`;
await $`git tag canary -f`;
await $`git push origin tag canary -f`;
