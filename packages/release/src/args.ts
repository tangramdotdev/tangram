import * as image from "./image.ts";
import { type Stage, stages, type Target, targets } from "./target.ts";

/** The arguments of a release. */
export type ReleaseArg = {
	allowNoSmoke: boolean;
	buildNumber: string | undefined;
	retry: boolean;
	sign: boolean;
	stages: Array<Stage>;
	targets: Array<Target>;
	version: string | undefined;
};

/** A command of the release program. */
export type Command =
	| { kind: "help"; usage: string }
	| { arg: ReleaseArg; kind: "release" }
	| {
			fast: boolean;
			kind: "image build";
			platform: image.Platform | undefined;
			tag: string | undefined;
	  }
	| { kind: "image publish"; tag: string | undefined }
	| { kind: "keys" }
	| { kind: "sparkle bootstrap" };

const localBuild = "pass --stage compile --stage package for a local build";

export const releaseUsage = `Usage: tg run .#release -- [--bootstrap] [--stage <compile|package|smoke|publish>] [--target <target>] [--version <version>] [--build-number <number>] [--no-sign] [--allow-no-smoke] [--retry]

Release Tangram. For each target, the compile stage builds the standalone executable with Cargo in its target directory, compiling each crate in a sandboxed Tangram build, and stages it in release/, and the package stage packages it in sandboxed Tangram builds: the tarball, and the deb and rpm of a GNU Linux target or the apk of a musl Linux target. The targets run concurrently. After every target is packaged, the package stage builds the macOS app, the AUR package, and the Linux repositories, the smoke stage smoke tests each target's artifacts, and the publish stage publishes the release.
Publishing is additive, so that machines that build different targets can each publish theirs. The publish stage publishes this run's targets and records them in the release's record, which also records the source commit, and then it updates the indexes over every target that the release has published: the apt and rpm repositories, the container image index, the Homebrew formula, the AUR package, and the GitHub release notes. A run refuses to add to a release that records a different commit, and a run of the same targets from the same commit replaces them. Signed packaging fetches the GNU Linux packages that other runs published, so that the repository metadata covers them.
Repeat --stage or --target to select more than one. The default is every stage, so a plain run publishes, which requires --version with a numeric release version, a GitHub tag of the version that points at the source commit, and signed packaging. These are checked before any work starts; ${localBuild}.
Without --target, the compile stage builds every target on Linux and the macOS targets on a Mac, and together with the package stage it builds only the targets that this machine can package: the Linux targets on Linux and the macOS targets on a Mac. The package stage alone packages every staged target, and the publish stage alone publishes the targets of the signed package manifest.
Each staged target includes its source revision and file checksums in release/tangram_<target>.json, and packaging rejects stale or changed files. macOS targets require both the tangram executable and its matching VFS provider library.
The smoke stage runs on an x86_64 Linux machine, which smoke tests its x86_64 Linux targets: for each artifact, a sandboxed Tangram build installs it the way a user would, from the tarball, the apt, rpm, or apk repository, or the container image, starts the server the way the artifact intends, and builds through it. A run whose smoke stage would include a target that this machine cannot smoke test, such as a macOS or aarch64 target, or that publishes without the smoke stage, requires --allow-no-smoke, which leaves such targets without smoke tests; this is checked before any work starts. Run \`tg run ./packages/release#smoke -- [--target <target>]\` to smoke test the packaged targets alone.
Use --retry to retry failed builds.
Use --bootstrap to release without a Tangram server, by running \`bun packages/release/src/release.ts --bootstrap\` with the same arguments. It compiles with Cargo alone, by default only the targets that this machine compiles without a cross toolchain, and packages, signs, and smoke tests with the same scripts on the host, whose programs it checks for before any work starts. It builds the container image with Docker, and reads the keys from the private key bucket with the authenticated cf CLI. A GNU Linux executable requires the glibc of the machine that compiled it, so signed packaging of a release version rejects one that requires a newer glibc than the release supports.
The package stage builds a container image for each GNU Linux target with Tangram and std.image, which requires Linux, and saves it under release/image/.
Packaging a macOS target requires both macOS targets, aarch64-darwin and x86_64-darwin, a Mac, and a numeric --version, and includes Tangram.dmg, a universal app that combines both targets' tangram executables and VFS provider libraries. Signed macOS packaging also requires a positive --build-number, and includes the Sparkle appcast.
Signing reads the release's keys from the local Tangram secrets that \`tg run ./packages/release#keys\` creates. The package stage signs the rpm and apk packages in sandboxed Tangram builds, generates the repository metadata over them in a sandboxed Tangram build, and then signs the metadata in sandboxed Tangram builds, which read the apt, rpm, and apk keys from their secrets and are never cached. On a Mac, it signs the macOS binaries, the app, and the disk image with the Developer ID identity in a temporary keychain, notarizes them with the App Store Connect API key, and signs the Sparkle update in a sandboxed Tangram build.
Use --no-sign for local unsigned packages and repository metadata.
Existing assets can be replaced, including for version 0.0.0.

Other commands, run with \`bun packages/release/src/release.ts <command>\`:
  image build [--bootstrap] [--fast] [--platform <linux/amd64|linux/arm64>] [--tag <tag>]  Build the container image and load it into Docker.
  image publish [--bootstrap] [--tag <tag>]  Build the container image for every platform, push each one, and publish an index of them.
  keys  Download the release's keys from the private key bucket with the authenticated cf CLI, and create or update their local Tangram secrets. Also run as \`tg run ./packages/release#keys\`.
  sparkle bootstrap  Create the production Sparkle key, or recover it from the key bucket, store it in its local Tangram secret, and write packages/macos/SparklePublicKey.txt.`;

export const smokeUsage = `Usage: tg run ./packages/release#smoke -- [--bootstrap] [--target <target>] [--version <version>] [--allow-no-smoke] [--retry]

Smoke test the packaged release targets, which runs the release's smoke stage alone. Run \`tg run .#release -- --help\` for the arguments.`;

/** Parse the arguments of the release program. */
export const parse = (args: Array<string>): Command => {
	const [first, second, ...rest] = args;
	if (first === "image" && second === "build") {
		return parseImageBuild(rest);
	}
	if (first === "image" && second === "publish") {
		return parseImagePublish(rest);
	}
	if (first === "image") {
		throw new Error("expected image build or image publish");
	}
	if (first === "keys") {
		if (args.length > 1) {
			throw new Error("the keys command takes no arguments");
		}
		return { kind: "keys" };
	}
	if (first === "sparkle") {
		if (second !== "bootstrap" || rest.length > 0) {
			throw new Error("expected sparkle bootstrap");
		}
		return { kind: "sparkle bootstrap" };
	}
	if (first === "smoke") {
		const smokeArgs = args.slice(1);
		if (smokeArgs.includes("--stage")) {
			throw new Error("the smoke command runs only the smoke stage");
		}
		if (smokeArgs.includes("-h") || smokeArgs.includes("--help")) {
			return { kind: "help", usage: smokeUsage };
		}
		return parseRelease(["--stage", "smoke", ...smokeArgs]);
	}
	return parseRelease(args);
};

/** Parse the arguments of a release. */
const parseRelease = (args: Array<string>): Command => {
	const arg: ReleaseArg = {
		allowNoSmoke: false,
		buildNumber: undefined,
		retry: false,
		sign: true,
		stages: [],
		targets: [],
		version: undefined,
	};
	for (let index = 0; index < args.length; index++) {
		const flag = args[index]!;
		const value = args[index + 1] ?? "";
		switch (flag) {
			case "--allow-no-smoke": {
				arg.allowNoSmoke = true;
				break;
			}
			case "--build-number": {
				if (!/^[1-9][0-9]*$/.test(value)) {
					throw new Error(
						"expected --build-number followed by a positive integer",
					);
				}
				arg.buildNumber = value;
				index++;
				break;
			}
			case "-h":
			case "--help": {
				return { kind: "help", usage: releaseUsage };
			}
			case "--no-sign": {
				arg.sign = false;
				break;
			}
			case "--retry": {
				arg.retry = true;
				break;
			}
			case "--stage": {
				const stage = stages.find((stage) => stage === value);
				if (stage === undefined) {
					throw new Error(
						`expected --stage followed by one of ${stages.join(", ")}`,
					);
				}
				if (!arg.stages.includes(stage)) {
					arg.stages.push(stage);
				}
				index++;
				break;
			}
			case "--target": {
				const target = targets.find((target) => target === value);
				if (target === undefined) {
					throw new Error(
						`expected --target followed by a release target ${targets.join(", ")}`,
					);
				}
				if (!arg.targets.includes(target)) {
					arg.targets.push(target);
				}
				index++;
				break;
			}
			case "--version": {
				if (!/^[0-9][0-9A-Za-z.+~-]*$/.test(value)) {
					throw new Error("expected --version followed by a package version");
				}
				arg.version = value;
				index++;
				break;
			}
			default: {
				throw new Error(`unknown release argument ${flag}`);
			}
		}
	}
	if (arg.stages.length === 0) {
		arg.stages = [...stages];
	}

	return { arg, kind: "release" };
};

const parseImageBuild = (args: Array<string>): Command => {
	let fast = false;
	let platform: image.Platform | undefined;
	let tag: string | undefined;
	for (let index = 0; index < args.length; index++) {
		const flag = args[index]!;
		const value = args[index + 1];
		switch (flag) {
			case "--fast": {
				fast = true;
				break;
			}
			case "--platform": {
				if (value === undefined || !image.isPlatform(value)) {
					throw new Error(
						`expected --platform followed by one of ${Object.keys(image.platforms).join(", ")}`,
					);
				}
				platform = value;
				index++;
				break;
			}
			case "--tag": {
				tag = tagValue(value);
				index++;
				break;
			}
			default: {
				throw new Error(`unknown image argument ${flag}`);
			}
		}
	}
	return { fast, kind: "image build", platform, tag };
};

const parseImagePublish = (args: Array<string>): Command => {
	let tag: string | undefined;
	for (let index = 0; index < args.length; index++) {
		const flag = args[index]!;
		if (flag !== "--tag") {
			throw new Error(`unknown image argument ${flag}`);
		}
		tag = tagValue(args[index + 1]);
		index++;
	}
	return { kind: "image publish", tag };
};

const tagValue = (value: string | undefined) => {
	if (value === undefined || value.length === 0 || value.startsWith("-")) {
		throw new Error("expected --tag followed by an image tag");
	}
	return value;
};
