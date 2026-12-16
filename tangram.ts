import * as javascriptClient from "./packages/clients/javascript";
import * as pythonClient from "./packages/clients/python";
import * as javascript from "./packages/javascript";
import * as python from "./packages/python";
import * as release_ from "./packages/release";
import * as tests from "./packages/tests";
import * as vscode from "./packages/vscode";
import { context } from "./scripts/context.tg.ts";
import { task } from "./scripts/task.tg.ts";

export { cli as tg };

const packages = [
	javascriptClient,
	pythonClient,
	javascript,
	python,
	release_,
	tests,
	vscode,
];

/** Take a leading `--bootstrap` from the arguments, and get the command that runs Cargo, which compiles with Tangram, or with Cargo alone when the flag is passed. */
const parse = (args_: Array<string>) => {
	const bootstrap = args_.slice(0, args_[0] === "--bootstrap" ? 1 : 0);
	const args = args_.slice(bootstrap.length);
	const cargo =
		bootstrap.length > 0
			? "cargo"
			: "tg run --build ./build.tg.ts#dev -- cargo";
	return { args, bootstrap, cargo };
};

/** Get the shell commands that set `target` to Cargo's target directory, which `CARGO_TARGET_DIR` overrides, and put a profile's executables first on the path. */
const target = (profile: string) =>
	`target=\${CARGO_TARGET_DIR:-target}; case "$target" in /*) ;; *) target="$PWD/$target" ;; esac; PATH="$target/${profile}:$PATH"; export PATH;`;

export const check = async (...args: Array<string>) => {
	await checkRust(...args);
	await checkPackages();
};

export const checkPackages = async () => {
	await Promise.all([...packages.map((pkg) => pkg.check()), checkScripts()]);
};

export const checkRust = async (...args: Array<string>) => {
	const { cwd } = await context();
	const { cargo } = parse(args);
	await tg.run`${cargo} clippy --all-features --all-targets --workspace`.cwd(
		cwd,
	);
};

export const checkScripts = async () => {
	const { cwd, env } = await context();
	await task(
		"scripts",
		"check",
		tg.run`oxlint tangram.ts build.tg.ts packages/release/*.tg.ts scripts/canary.ts scripts/*.tg.ts packages/*/tangram.ts packages/clients/*/tangram.ts scripts/*/tangram.ts && uv run --locked python -m ruff check scripts/*.py`
			.cwd(cwd)
			.env(env),
	);
};

export const format = async () => {
	await formatRust();
	await formatPackages();
};

export const formatPackages = async () => {
	await Promise.all([...packages.map((pkg) => pkg.format()), formatScripts()]);
};

export const formatRust = async () => {
	const { cwd } = await context();
	await task("rust", "format", tg.run`cargo fmt --all`.cwd(cwd));
};

export const formatScripts = async () => {
	const { cwd, env } = await context();
	await task(
		"scripts",
		"format",
		tg.run`oxfmt --write tangram.ts build.tg.ts packages/release/*.tg.ts scripts/canary.ts scripts/*.tg.ts packages/*/tangram.ts packages/clients/*/tangram.ts scripts/*/tangram.ts && uv run --locked python -m ruff format scripts/*.py`
			.cwd(cwd)
			.env(env),
	);
};

export const build = async (...args_: Array<string>) => {
	const { cwd, env } = await context();
	const { args, cargo } = parse(args_);
	await tg.run`${cargo} build --all-features "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const canary = async (...args: Array<string>) => {
	const { cwd, env } = await context();
	await tg.run`bun scripts/canary.ts "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const clean = async () => {
	const { cwd } = await context();
	await tg.run`rm -rf .tangram node_modules target`.cwd(cwd);
};

const cli = async (...args_: Array<string>) => {
	const { cwd, env } = await context();
	const { args, bootstrap } = parse(args_);
	await build(...bootstrap, "--bin", "tangram");
	await tg.run`${target("debug")} "$target/debug/tangram" -c .config/tangram/config.json -d .tangram "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const cliRelease = async (...args_: Array<string>) => {
	const { cwd, env } = await context();
	const { args, bootstrap } = parse(args_);
	await build(...bootstrap, "--release", "--bin", "tangram");
	await tg.run`${target("release")} "$target/release/tangram" -c .config/tangram/config.json -d .tangram "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const cliSudo = async (...args_: Array<string>) => {
	const { cwd, env } = await context();
	const { args, bootstrap } = parse(args_);
	await build(...bootstrap);
	await tg.run`${target("debug")} sudo "$target/debug/tangram" -c .config/tangram/config.json -d .tangram "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

/** Build the container image with Tangram and load it into Docker. With `--bootstrap-and-monkey-patch [<image>]`, build the CLI with Cargo alone instead, and replace the executable of an existing image with it, which is the published image by default. */
export const image = async (...args_: Array<string>) => {
	const { cwd, env } = await context();
	const index = args_.indexOf("--bootstrap-and-monkey-patch");
	if (index === -1) {
		await tg.run`bun packages/release/src/release.ts image build "$@"`
			.executable("sh")
			.args(["--", ...args_])
			.cwd(cwd)
			.env(env);
		return;
	}

	// Take the image that follows the flag, if there is one, as the image whose executable to replace.
	const next = args_[index + 1];
	const base = next !== undefined && !next.startsWith("--") ? [next] : [];
	const args = [
		"--bootstrap",
		...base.flatMap((image) => ["--base", image]),
		...args_.slice(0, index),
		...args_.slice(index + 1 + base.length),
	];
	await tg.run`nu scripts/image.nu "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const imagePush = async (...args: Array<string>) => {
	const { cwd, env } = await context();
	await tg.run`revision=$(python3 scripts/version.py) && docker push ghcr.io/tangramdotdev/tangram:"$revision" "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const imagePublish = async (...args: Array<string>) => {
	const { cwd, env } = await context();
	await tg.run`bun packages/release/src/release.ts image publish "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const install = async (...args: Array<string>) => {
	const { cwd, env } = await context();
	await tg.run`nu scripts/install.nu "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const installDev = async (...args: Array<string>) => {
	const { cwd, env } = await context();
	await tg.run`nu scripts/install.nu --dev "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const release = async (...args: Array<string>) => {
	await release_.default(...args);
};

export const run = async (...args_: Array<string>) => {
	const { cwd, env } = await context();
	const { args, bootstrap } = parse(args_);
	await build(...bootstrap, "--bin", "tangram");
	await tg.run`${target("debug")} "$target/debug/tangram" -c .config/tangram/config.json -d .tangram run -b "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const runRelease = async (...args_: Array<string>) => {
	const { cwd, env } = await context();
	const { args, bootstrap } = parse(args_);
	await build(...bootstrap, "--release", "--bin", "tangram");
	await tg.run`${target("release")} "$target/release/tangram" -c .config/tangram/config.json -d .tangram run -b "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const test = async (...args: Array<string>) => {
	await javascriptClient.test();
	await pythonClient.test();
	await testRust(...args.filter((arg) => arg === "--bootstrap"));
	await tests.test(...args);
};

export const testRust = async (...args_: Array<string>) => {
	const { cwd, env } = await context();
	const { args, cargo } = parse(args_);
	await tg.run`${cargo} nextest run --all-features --no-fail-fast --workspace "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};
