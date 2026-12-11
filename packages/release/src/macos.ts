import * as fs from "node:fs/promises";
import * as path from "node:path";
import * as bootstrap from "./bootstrap.ts";
import * as bundle from "./bundle.ts";
import * as codesign from "./codesign.ts";
import * as dmg from "./dmg.ts";
import * as file from "./file.ts";
import * as process_ from "./process.ts";
import * as source from "./source.ts";
import * as sparkle from "./sparkle.ts";
import * as stage from "./stage.ts";
import { providerName, type Target } from "./target.ts";
import { info } from "./task.ts";

/** The macOS targets, whose executables and VFS provider libraries the universal app combines. */
export const targets: Array<Target> = ["aarch64-darwin", "x86_64-darwin"];

/** The architectures of the universal app. */
const architectures = ["arm64", "x86_64"];

/** The executables of the app that must be universal. */
const executables = [
	"Contents/MacOS/Tangram",
	"Contents/Helpers/tangram",
	"Contents/Extensions/TangramFSKit.appex/Contents/MacOS/TangramFSKit",
];

/** The macOS identifiers that packages/macos/scripts/identifiers.nu computes from the xcconfig files. */
type Identifiers = {
	app_bundle_id: { release: string };
	app_group_identifier: string;
	development_team: string;
	fskit_bundle_id: { release: string };
};

export type Options = {
	buildNumber: string | undefined;
	sign: boolean;
	version: string;
};

/** Build the universal macOS app with the staged tangram executables and VFS provider libraries of both macOS targets, and place Tangram.dmg, and its Sparkle appcast when signing, in release/. */
export const package_ = async (options: Options) => {
	const commit = await source.revision();
	for (const target of targets) {
		await stage.validate(stage.directory, target, commit);
	}
	await file.withTemporaryDirectory(
		stage.directory,
		".macos.",
		async (staged) => {
			// Combine the tangram executables and the VFS provider libraries of both targets into universal copies, which preserves the staged files.
			const tangram = path.join(staged, "tangram");
			const provider = path.join(staged, "libtangram_vfs_provider.a");
			await process_.exec([
				"lipo",
				"-create",
				...targets.map(stage.binary),
				"-output",
				tangram,
			]);
			await process_.exec([
				"lipo",
				"-create",
				...targets.map((target) =>
					path.join(stage.directory, providerName(target)),
				),
				"-output",
				provider,
			]);

			// Build the app.
			const distribution = await app({ ...options, provider, tangram });

			// Copy the files before replacing any of them.
			const names = options.sign
				? ["Tangram.dmg", sparkle.appcastName]
				: ["Tangram.dmg"];
			for (const name of names) {
				await file.install(
					path.join(distribution, name),
					path.join(staged, name),
					0o644,
				);
			}
			for (const name of names) {
				await file.place(
					path.join(staged, name),
					path.join(stage.directory, name),
				);
			}
		},
	);
};

/** Build, sign, and notarize the universal app with a universal tangram executable and VFS provider library, and create its disk image and, when signing, its Sparkle appcast in packages/macos/build/Distribution, which this returns. */
const app = async (arg: Options & { provider: string; tangram: string }) => {
	const { sign, version } = arg;
	const macos = path.join(source.root, "packages/macos");
	const buildPath = path.join(macos, "build/Distribution");
	const archivePath = path.join(buildPath, "Tangram.xcarchive");
	const derivedDataPath = path.join(buildPath, "DerivedData");
	const exportPath = path.join(buildPath, "Export");
	const archivedApp = path.join(
		archivePath,
		"Products/Applications/Tangram.app",
	);
	const appPath = sign ? path.join(exportPath, "Tangram.app") : archivedApp;
	const dmgPath = path.join(buildPath, "Tangram.dmg");
	const appcastPath = path.join(buildPath, sparkle.appcastName);
	const project = path.join(macos, "Tangram.xcodeproj");
	const resultBundlePath = path.join(buildPath, "TangramArchive.xcresult");
	const libraryPath = path.join(buildPath, "Libraries");
	const sourcePath = path.resolve(arg.tangram);
	const providerPath = path.resolve(arg.provider);
	const doctor = path.join(macos, "scripts/doctor.nu");

	// Check the version, the build number, and the Sparkle key.
	const buildNumber = arg.buildNumber ?? (sign ? "" : "1");
	if (!/^[0-9]+\.[0-9]+\.[0-9]+$/.test(version)) {
		throw new Error("expected a numeric macOS release version");
	}
	if (!sparkle.buildNumber.test(buildNumber)) {
		throw new Error("pass a positive --build-number for the macOS release");
	}
	let publicKey: string;
	if (sign) {
		if (!(await file.exists(sparkle.publicKeyPath))) {
			throw new Error(
				"set up the production Sparkle key before packaging a macOS release",
			);
		}
		publicKey = (await Bun.file(sparkle.publicKeyPath).text()).trim();
		if (!/^[A-Za-z0-9+/]{43}=$/.test(publicKey)) {
			throw new Error("the production Sparkle public key is invalid");
		}
	} else {
		publicKey = process.env.TANGRAM_SPARKLE_TEST_PUBLIC_KEY ?? "";
	}
	const feedUrl = sign
		? "https://pkgs.tangram.dev/stable/macos/appcast.xml"
		: (process.env.TANGRAM_SPARKLE_TEST_FEED_URL ?? "");
	const ids = await identifiers();
	const signing = {
		appBundleId: ids.app_bundle_id.release,
		appGroup: ids.app_group_identifier,
		fskitBundleId: ids.fskit_bundle_id.release,
		team: ids.development_team,
	};
	if (sign) {
		const profile = bundle.profilePath(signing.fskitBundleId);
		if (!(await file.exists(profile))) {
			throw new Error(
				`expected the Developer ID provisioning profile of the file system extension at ${profile}`,
			);
		}
		const extensionEntitlements = await bundle.parseEntitlements(
			await bundle.entitlements(
				path.join(macos, "TangramFSKit/Resources/TangramFSKit.entitlements"),
				signing,
				signing.fskitBundleId,
			),
		);
		bundle.checkProfile(await bundle.readProfile(profile), {
			entitlements: extensionEntitlements,
			now: new Date(),
			team: signing.team,
		});
	}
	step("Checking the macOS release environment");
	await process_.exec(
		sign
			? [
					"nu",
					doctor,
					"--prebuilt",
					"--release",
					...(bootstrap.enabled ? ["--bootstrap"] : []),
				]
			: ["nu", doctor, "--prebuilt"],
	);

	await file.remove(buildPath);
	await fs.mkdir(libraryPath, { recursive: true });
	step("Checking the tangram executable and VFS provider library");
	for (const input of [sourcePath, providerPath]) {
		if (!(await file.isFile(input))) {
			throw new Error(`the file was not found at ${input}`);
		}
		await verifyArchitectures(input);
	}

	// Give the provider library the name that the extension links.
	await file.install(
		providerPath,
		path.join(libraryPath, "libtangram_vfs_provider.a"),
		0o644,
	);

	step("Generating the Xcode project");
	const env = {
		TANGRAM_DEVELOPMENT_TEAM: signing.team,
	};
	await process_.exec(
		["xcodegen", "generate", "--spec", path.join(macos, "project.yml")],
		{ env },
	);

	step("Archiving the universal Tangram app");
	await process_.exec(
		[
			"xcodebuild",
			"CODE_SIGNING_ALLOWED=NO",
			"-archivePath",
			archivePath,
			"-configuration",
			"Release",
			"-derivedDataPath",
			derivedDataPath,
			"-destination",
			"generic/platform=macOS",
			"-project",
			project,
			"-resultBundlePath",
			resultBundlePath,
			"-scheme",
			"Tangram",
			"-showBuildTimingSummary",
			`ARCHS=${architectures.join(" ")}`,
			`CURRENT_PROJECT_VERSION=${buildNumber}`,
			`LIBRARY_SEARCH_PATHS=${libraryPath}`,
			`MARKETING_VERSION=${version}`,
			"ONLY_ACTIVE_ARCH=NO",
			`TANGRAM_EXECUTABLE_PATH=${sourcePath}`,
			`TANGRAM_SPARKLE_FEED_URL=${feedUrl}`,
			`TANGRAM_SPARKLE_PUBLIC_KEY=${publicKey}`,
			"archive",
		],
		{ env },
	);
	if (
		!(await file.exists(path.join(archivedApp, "Contents/Helpers/tangram")))
	) {
		throw new Error("the archive does not contain the tangram executable");
	}

	// Sign a copy of the unsigned archived app, and notarize the app and its disk image, with the Developer ID identity and the App Store Connect API key from the local secrets, and sign the Sparkle update.
	const finish = async (credentials: codesign.Credentials | undefined) => {
		if (credentials !== undefined) {
			step("Signing Tangram with the Developer ID identity");
			await fs.mkdir(exportPath, { recursive: true });
			await process_.exec(["ditto", archivedApp, appPath]);
			if (!credentials.name.endsWith(`(${signing.team})`)) {
				throw new Error(
					`the Developer ID identity is not of the team ${signing.team}`,
				);
			}
			await bundle.sign(appPath, credentials, signing);
		}
		if (!(await file.exists(appPath))) {
			throw new Error(`the app was not found at ${appPath}`);
		}
		if (
			!(await file.isExecutable(path.join(appPath, "Contents/Helpers/tangram")))
		) {
			throw new Error("the app does not contain the tangram executable");
		}
		step("Checking that the app is universal");
		for (const executable of executables) {
			await verifyArchitectures(path.join(appPath, executable));
		}
		if (credentials !== undefined) {
			await verifySigning(appPath, credentials.name);
		}

		step("Creating the drag-to-Applications disk image");
		await dmg.create(appPath, dmgPath);
		if (credentials !== undefined) {
			await process_.exec([
				"codesign",
				"--sign",
				credentials.identity,
				"--keychain",
				credentials.keychain,
				"--timestamp",
				dmgPath,
			]);
			await codesign.notarize(dmgPath, credentials);
			await process_.exec(["xcrun", "stapler", "staple", dmgPath]);
			await process_.exec(["xcrun", "stapler", "validate", dmgPath]);
			await process_.exec(["codesign", "--verify", "--strict", dmgPath]);
			await process_.exec([
				"spctl",
				"--assess",
				"--type",
				"open",
				"--context",
				"context:primary-signature",
				"--verbose=2",
				dmgPath,
			]);

			// Staple the ticket that the disk image submission also created for the bundled app.
			await process_.exec(["xcrun", "stapler", "staple", appPath]);
			await process_.exec(["xcrun", "stapler", "validate", appPath]);
			await process_.exec([
				"codesign",
				"--verify",
				"--deep",
				"--strict",
				"--verbose=2",
				appPath,
			]);
			await process_.exec(["spctl", "-a", "-vvv", "-t", "exec", appPath]);
		}
		await process_.exec(["hdiutil", "verify", dmgPath]);

		if (credentials !== undefined) {
			step("Signing the Sparkle update");
			const minimumSystemVersion = await process_.text([
				"plutil",
				"-extract",
				"LSMinimumSystemVersion",
				"raw",
				path.join(appPath, "Contents/Info.plist"),
			]);
			await sparkle.appcast({
				build: buildNumber,
				dmg: dmgPath,
				minimumSystemVersion,
				output: appcastPath,
				version,
			});
		}
	};
	if (sign) {
		await codesign.withCredentials(finish);
	} else {
		await finish(undefined);
	}

	info(`Packaged Tangram at ${dmgPath}.`);

	return buildPath;
};

/** Read the macOS identifiers with packages/macos/scripts/identifiers.nu, which is their one source of truth. */
const identifiers = async () => {
	const output = await process_.text([
		"nu",
		"--no-config-file",
		"-c",
		"use packages/macos/scripts/identifiers.nu; identifiers | to json --raw",
	]);
	const identifiers = JSON.parse(output) as Identifiers;

	return identifiers;
};

/** Check that a Mach-O file contains every architecture of the universal app. */
const verifyArchitectures = async (input: string) => {
	const present = (await process_.text(["lipo", "-archs", input])).split(" ");
	const missing = architectures.filter(
		(architecture) => !present.includes(architecture),
	);
	if (missing.length > 0) {
		throw new Error(`${input} is not built for ${missing.join(", ")}`);
	}
};

/** Check that the exported app is signed with the Developer ID Application identity and a secure timestamp. */
const verifySigning = async (app: string, identity: string) => {
	await process_.exec([
		"codesign",
		"--verify",
		"--deep",
		"--strict",
		"--verbose=2",
		app,
	]);
	const signature = await process_.run(
		["codesign", "-dv", "--verbose=4", app],
		{ check: false, stderr: "capture" },
	);
	const details = signature.stdout + signature.stderr;
	const authority = details
		.split("\n")
		.find((line) => line.startsWith("Authority=Developer ID Application"));
	if (signature.exitCode !== 0 || authority !== `Authority=${identity}`) {
		throw new Error(
			`the exported app is not signed with the identity ${identity}`,
		);
	}
	if (!details.includes("Timestamp=")) {
		throw new Error(
			"the exported app does not have a secure signing timestamp",
		);
	}
};

const step = (message: string) => {
	info(`\n==> ${message}`);
};
