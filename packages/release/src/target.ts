/** The stages of a release, in the order that they run. */
export const stages = ["compile", "package", "smoke", "publish"] as const;

export type Stage = (typeof stages)[number];

/** The release targets. */
export const targets = [
	"aarch64-darwin",
	"aarch64-linux-gnu",
	"aarch64-linux-musl",
	"aarch64-linux-musl-static",
	"x86_64-darwin",
	"x86_64-linux-gnu",
	"x86_64-linux-musl",
	"x86_64-linux-musl-static",
] as const;

export type Target = (typeof targets)[number];

/** The architectures of the release targets. */
export const architectures = ["aarch64", "x86_64"] as const;

export type Architecture = (typeof architectures)[number];

/** A numeric release version, which publishing requires. */
export const stableVersion =
	/^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$/;

/** Check whether a string is a release target. */
export const isTarget = (value: string): value is Target =>
	targets.some((target) => target === value);

export const isDarwin = (target: Target) => target.endsWith("-darwin");

export const isGnu = (target: Target) => target.endsWith("-linux-gnu");

export const isMusl = (target: Target) => target.endsWith("-linux-musl");

/** Get the architecture of a target. */
export const architecture = (target: Target): Architecture =>
	target.startsWith("aarch64") ? "aarch64" : "x86_64";

/** Get the Debian and Docker name of an architecture. */
export const debArchitecture = (architecture: Architecture) =>
	architecture === "aarch64" ? "arm64" : "amd64";

/** Get the operating system of this machine. */
export const os = (): "darwin" | "linux" =>
	process.platform === "darwin" ? "darwin" : "linux";

/** Check whether this machine can smoke test a target, which an x86_64 Linux machine can for its x86_64 Linux targets. */
export const smokeTestable = (target: Target) =>
	process.platform === "linux" &&
	process.arch === "x64" &&
	target.startsWith("x86_64-linux-");

/** Get the name of a target's staged executable in release/. */
export const binaryName = (target: Target) => `tangram_${target}`;

/** Get the name of a macOS target's staged VFS provider library in release/. */
export const providerName = (target: Target) =>
	`libtangram_vfs_provider_${target}.a`;

/** Get the name of a target's tarball in release/. */
export const tarballName = (target: Target) => `tangram_${target}.tar.gz`;

export const debName = (version: string, architecture: Architecture) =>
	`tangram_${version}_${debArchitecture(architecture)}.deb`;

export const rpmName = (version: string, architecture: Architecture) =>
	`tangram-${version.replaceAll("-", "~")}-1.${architecture}.rpm`;

export const apkName = (version: string) => {
	const apkVersion = version.replace(
		/-(alpha|beta|pre|rc)\.?([0-9]*)$/,
		"_$1$2",
	);
	return `tangramdotdev-${apkVersion}-r0.apk`;
};

/** Get the name of the container image archive of an architecture in release/image/. */
export const imageName = (version: string, architecture: Architecture) =>
	`tangram_${version}_${debArchitecture(architecture)}.tar`;

/** Get the architectures of the GNU Linux targets among the targets. */
export const gnuArchitectures = (targets: ReadonlyArray<string>) =>
	architectures.filter((architecture) =>
		targets.includes(`${architecture}-linux-gnu`),
	);

/** Get the architectures of the dynamically linked musl Linux targets among the targets. */
export const muslArchitectures = (targets: ReadonlyArray<string>) =>
	architectures.filter((architecture) =>
		targets.includes(`${architecture}-linux-musl`),
	);
