import * as fs from "node:fs/promises";
import * as path from "node:path";
import { type Command, parse, type ReleaseArg } from "./args.ts";
import * as bootstrap from "./bootstrap.ts";
import { compile } from "./compile.ts";
import * as file from "./file.ts";
import * as image from "./image.ts";
import * as interrupt from "./interrupt.ts";
import * as keys from "./keys.ts";
import * as macos from "./macos.ts";
import * as package_ from "./package.ts";
import * as publish from "./publish.ts";
import * as sign from "./sign.ts";
import { smoke } from "./smoke.ts";
import * as source from "./source.ts";
import * as sparkle from "./sparkle.ts";
import * as stage from "./stage.ts";
import {
	architecture,
	binaryName,
	debArchitecture,
	isDarwin,
	isGnu,
	isMusl,
	os,
	smokeTestable,
	stableVersion,
	type Target,
	targets,
} from "./target.ts";
import { all, task } from "./task.ts";

const localBuild = "pass --stage compile --stage package for a local build";

/** Release Tangram, or run another command of the release program. Run `tg run .#release -- --help` for the arguments. */
const main = async (args: Array<string>) => {
	interrupt.install();
	process.chdir(source.root);
	const command = parse(args.filter((arg) => arg !== "--bootstrap"));
	if (!args.includes("--bootstrap")) {
		await run(command);
		return;
	}
	if (command.kind === "keys" || command.kind === "sparkle bootstrap") {
		throw new Error(`${command.kind} does not accept --bootstrap`);
	}
	await bootstrap.run(() => run(command));
};

/** Run a command of the release program. */
const run = async (command: Command) => {
	switch (command.kind) {
		case "help": {
			console.log(command.usage);
			break;
		}
		case "image build": {
			await image.build(command);
			break;
		}
		case "image publish": {
			await image.publish(command.tag);
			break;
		}
		case "keys": {
			await keys.sync();
			break;
		}
		case "release": {
			await release(command.arg);
			break;
		}
		case "sparkle bootstrap": {
			await sparkle.bootstrap();
			break;
		}
	}
};

/** Release Tangram: check what the run requires before any work starts, and then run its stages. */
const release = async (arg: ReleaseArg) => {
	const compile_ = arg.stages.includes("compile");
	const packaging = arg.stages.includes("package");
	const smoking = arg.stages.includes("smoke");
	const publishing = arg.stages.includes("publish");

	// Select the targets.
	let selected = arg.targets;
	if (selected.length === 0 && compile_ && bootstrap.enabled) {
		selected = await bootstrap.hostTargets();
	} else if (selected.length === 0 && compile_) {
		selected = targets.filter((target) =>
			os() === "darwin" ? isDarwin(target) : !packaging || !isDarwin(target),
		);
	} else if (selected.length === 0 && (packaging || smoking)) {
		const staged = await Promise.all(
			targets.map((target) =>
				file.exists(path.join(stage.directory, binaryName(target))),
			),
		);
		selected = targets.filter(
			(target, index) =>
				staged[index] && (packaging || !smoking || smokeTestable(target)),
		);
		if (selected.length === 0) {
			throw new Error("no Tangram binaries are staged in release/");
		}
	}

	// Check what publishing and smoke testing require before any work starts.
	if (
		publishing &&
		(arg.version === undefined || !stableVersion.test(arg.version))
	) {
		throw new Error(
			`publishing requires --version with a numeric release version, so pass --version, or ${localBuild}`,
		);
	}
	if (publishing && !arg.sign) {
		throw new Error(
			`publishing requires signed packaging, so remove --no-sign, or ${localBuild}`,
		);
	}
	const unsmoked = selected.filter((target) => !smokeTestable(target));
	if (smoking && unsmoked.length > 0 && !arg.allowNoSmoke) {
		throw new Error(
			`this machine cannot smoke test ${unsmoked.join(", ")}, so smoke test on a machine that can, or pass --allow-no-smoke to leave ${unsmoked.length === 1 ? "it" : "them"} without smoke tests`,
		);
	}
	if (publishing && !smoking && !arg.allowNoSmoke) {
		throw new Error(
			"publishing requires the smoke stage, so add --stage smoke, or pass --allow-no-smoke to publish without smoke tests",
		);
	}
	if (publishing && arg.version !== undefined) {
		const version = arg.version;
		await task("release", "check the tag", () => publish.check(version));
	}

	// Check that this machine can compile and package the targets before any work starts.
	if (compile_ && os() === "darwin") {
		if (selected.some((target) => !isDarwin(target))) {
			throw new Error("a macOS machine cannot build Linux release targets");
		}
	}
	const darwin = selected.filter(isDarwin);
	const gnu = selected.filter(isGnu);
	if (packaging && darwin.length > 0) {
		const missing = macos.targets.filter((target) => !darwin.includes(target));
		if (missing.length > 0) {
			throw new Error(
				`packaging the universal macOS app requires both aarch64-darwin and x86_64-darwin, so compile and select ${missing.join(" and ")} too`,
			);
		}
		if (os() !== "darwin") {
			throw new Error("packaging the macOS app requires macOS");
		}
		if (arg.version === undefined || !stableVersion.test(arg.version)) {
			throw new Error(
				"packaging the macOS app requires a numeric release version",
			);
		}
		if (arg.sign && arg.buildNumber === undefined) {
			throw new Error("pass a positive --build-number for the macOS release");
		}
	}
	if (packaging && gnu.length > 0 && os() !== "linux") {
		throw new Error(
			`building the container image for ${gnu.join(", ")} requires Linux`,
		);
	}

	if (bootstrap.enabled) {
		await bootstrap.check(arg.stages, selected, arg.sign);
	}

	// Remove the manifest of an earlier signed packaging, so that only this packaging's manifest can be published.
	const version = arg.version ?? (await source.workspaceVersion());
	const manifest = path.join(stage.directory, "manifest.json");
	if (packaging && (await file.exists(manifest))) {
		await fs.rm(manifest);
	}

	// Compile and package each target. Without a server, check the glibc that a GNU Linux executable requires as soon as it is compiled, before any packaging of a signed release version.
	const options = { retry: arg.retry };
	const checkGlibc =
		bootstrap.enabled && arg.sign && stableVersion.test(version);
	await all(
		selected.map(async (target) => {
			if (compile_) {
				await task(target, "compile", () => compile(target, options));
			}
			if (!packaging) {
				return;
			}
			if (checkGlibc && isGnu(target)) {
				await bootstrap.checkGlibc(target);
			}
			await packageTarget(target, version, arg);
		}),
	);

	// Build the macOS app, the AUR package, and the Linux repositories from every packaged target. Sign the packages before generating the repository metadata over them, and then sign the metadata.
	if (packaging) {
		await packageRelease(selected, version, arg);
	}

	// Smoke test the artifacts of each target that this machine can smoke test.
	if (smoking) {
		await all(
			selected
				.filter(smokeTestable)
				.map((target) =>
					task(target, "smoke", () => smoke(target, version, options)),
				),
		);
	}

	// Publish the release.
	if (publishing) {
		await task("release", "publish", () => publish.publish(version, selected));
	}
};

/** Package one target: its tarball, and its deb, rpm, and container image or its apk. */
const packageTarget = async (
	target: Target,
	version: string,
	arg: ReleaseArg,
) => {
	const options = { retry: arg.retry };
	await task(target, "tarball", () =>
		package_.tarball(target, { ...options, sign: arg.sign }),
	);
	if (isGnu(target)) {
		const platform = `linux/${debArchitecture(architecture(target))}` as const;
		await all([
			task(target, "deb", () => package_.deb(target, version, options)),
			task(target, "rpm", () => package_.rpm(target, version, options)),
			task(target, "image", () => image.package_(platform, version)),
		]);
	} else if (isMusl(target)) {
		await task(target, "apk", () => package_.apk(target, version, options));
	}
};

/** Build the macOS app, the AUR package, and the Linux repositories from the packaged targets, and write the manifest of a signed packaging. */
const packageRelease = async (
	selected: Array<Target>,
	version: string,
	arg: ReleaseArg,
) => {
	const options = { retry: arg.retry };
	const darwin = selected.filter(isDarwin);
	const gnu = selected.filter(isGnu);
	const linux = selected.filter((target) => isGnu(target) || isMusl(target));

	// Fetch the GNU Linux packages that other runs published for the release, so that the repository metadata of a signed packaging covers them.
	const publishable = arg.sign && stableVersion.test(version);
	let published: Array<Target> = [];
	if (publishable) {
		await task("release", "fetch the published packages", () =>
			publish.fetch(version, selected),
		);
		const others = Object.keys(
			JSON.parse(
				await Bun.file(path.join(stage.directory, "published.json")).text(),
			) as Record<string, unknown>,
		);
		published = targets.filter(
			(target) => gnu.length > 0 && isGnu(target) && others.includes(target),
		);
	}
	if (darwin.length > 0) {
		await task("macos", "app", () =>
			macos.package_({
				buildNumber: arg.buildNumber,
				sign: arg.sign,
				version,
			}),
		);
	}
	if (gnu.length > 0) {
		await task("release", "aur", () => package_.aur(version, gnu, options));
	}
	const indexed = [...linux, ...published];
	if (linux.length > 0) {
		if (arg.sign) {
			await task("release", "sign packages", () =>
				sign.signPackages(version, linux),
			);
		}
		await task("release", "repositories", () =>
			package_.repository(version, indexed, options),
		);
		if (arg.sign) {
			await task("release", "sign repositories", () =>
				sign.signRepositories(indexed),
			);
		}
	}
	if (publishable) {
		await task("release", "manifest", () =>
			publish.manifest(version, selected),
		);
	}
};

if (import.meta.main) {
	try {
		await main(process.argv.slice(2));
	} catch (error) {
		console.error(
			`error: ${error instanceof Error ? error.message : String(error)}`,
		);
		process.exit(1);
	}
}
