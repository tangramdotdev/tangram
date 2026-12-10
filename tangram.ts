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
		bootstrap.length > 0 ? "cargo" : "tg run --build ./build.tg.ts#run --";
	return { args, bootstrap, cargo };
};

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
	const path = tg.path.join(cwd, "target/debug");
	env.PATH = await tg.Mutation.prefix(
		`${path}:${tg.path.join(cwd, "node_modules/.bin")}`,
		":",
	);
	await tg.run`"\${CARGO_TARGET_DIR:-target}/debug/tangram" -c .config/tangram/config.json -d .tangram "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const cliRelease = async (...args_: Array<string>) => {
	const { cwd, env } = await context();
	const { args, bootstrap } = parse(args_);
	await build(...bootstrap, "--release", "--bin", "tangram");
	const path = tg.path.join(cwd, "target/release");
	env.PATH = await tg.Mutation.prefix(
		`${path}:${tg.path.join(cwd, "node_modules/.bin")}`,
		":",
	);
	await tg.run`"\${CARGO_TARGET_DIR:-target}/release/tangram" -c .config/tangram/config.json -d .tangram "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const cliSudo = async (...args_: Array<string>) => {
	const { cwd, env } = await context();
	const { args, bootstrap } = parse(args_);
	await build(...bootstrap);
	const path = tg.path.join(cwd, "target/debug");
	env.PATH = await tg.Mutation.prefix(
		`${path}:${tg.path.join(cwd, "node_modules/.bin")}`,
		":",
	);
	await tg.run`sudo target/debug/tangram -c .config/tangram/config.json -d .tangram "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const imageBuild = async (...args: Array<string>) => {
	const { cwd, env } = await context();
	await tg.run`bun packages/release/src/release.ts image build "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const imageCargo = async (...args: Array<string>) => {
	const { cwd, env } = await context();
	await tg.run`nu scripts/image.nu "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const imagePush = async (...args: Array<string>) => {
	const { cwd, env } = await context();
	await tg.run`docker push ghcr.io/tangramdotdev/tangram:latest "$@"`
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
	const path = tg.path.join(cwd, "target/debug");
	env.PATH = await tg.Mutation.prefix(
		`${path}:${tg.path.join(cwd, "node_modules/.bin")}`,
		":",
	);
	await tg.run`"\${CARGO_TARGET_DIR:-target}/debug/tangram" -c .config/tangram/config.json -d .tangram run -b "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const runRelease = async (...args_: Array<string>) => {
	const { cwd, env } = await context();
	const { args, bootstrap } = parse(args_);
	await build(...bootstrap, "--release", "--bin", "tangram");
	const path = tg.path.join(cwd, "target/release");
	env.PATH = await tg.Mutation.prefix(
		`${path}:${tg.path.join(cwd, "node_modules/.bin")}`,
		":",
	);
	await tg.run`"\${CARGO_TARGET_DIR:-target}/release/tangram" -c .config/tangram/config.json -d .tangram run -b "$@"`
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
