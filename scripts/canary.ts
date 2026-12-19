import { $ } from "bun";
import { compile } from "../packages/release/src/compile.ts";

await $`rm -rf release && mkdir release`;

const hash = (await $`python3 scripts/version.py`).text().trim();

const targets = {
	"aarch64-darwin": "aarch64-apple-darwin",
	"aarch64-linux-gnu": "aarch64-unknown-linux-gnu",
	"x86_64-darwin": "x86_64-apple-darwin",
	"x86_64-linux-gnu": "x86_64-unknown-linux-gnu",
} as const;

// Compile each target with Cargo alone, or with the release's compilation, whose files replace Cargo's.
if (process.argv.includes("--bootstrap")) {
	await $`cargo build --locked --release --target aarch64-apple-darwin --target aarch64-unknown-linux-gnu --target x86_64-apple-darwin --target x86_64-unknown-linux-gnu`.env(
		{
			...process.env,
			TANGRAM_CLI_COMMIT_HASH: hash,
		},
	);
} else {
	await Promise.all(
		Object.entries(targets).map(async ([target, triple]) => {
			await compile(target as keyof typeof targets, { retry: false });
			await $`mkdir -p target/${triple}/release && mv release/tangram_${target} target/${triple}/release/tangram`;
		}),
	);
	await $`rm -rf release && mkdir release`;
}

for (const [target, triple] of Object.entries(targets)) {
	const archiveName = `tangram_${target.replace("-linux-gnu", "-linux")}.tar.gz`;
	const releasePath = `target/${triple}/release`;
	await $`ln -sfn tangram ${releasePath}/tg && ln -sfn tangram ${releasePath}/tgx`;
	await $`tar -czf release/${archiveName} -C ${releasePath} tangram tg tgx`;
}

await $`gh release upload canary release/* --clobber`;
await $`git tag canary -f`;
await $`git push origin tag canary -f`;
