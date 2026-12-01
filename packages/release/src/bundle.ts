import { createHash } from "node:crypto";
import * as fs from "node:fs/promises";
import * as path from "node:path";
import type * as codesign from "./codesign.ts";
import * as file from "./file.ts";
import * as process_ from "./process.ts";
import * as source from "./source.ts";

/** The identifiers of the app that the signature names: the team, the app group, and the bundle identifiers of the app and its file system extension. */
export type Identifiers = {
	appBundleId: string;
	appGroup: string;
	fskitBundleId: string;
	team: string;
};

/** A decoded provisioning profile: its name, team, entitlements, expiration, whether it provisions all devices, which a Developer ID profile does, and the SHA-1 hashes of the certificates that it allows. */
export type Profile = {
	certificates: Array<string>;
	entitlements: Record<string, unknown>;
	expiration: Date;
	name: string;
	provisionsAllDevices: boolean;
	team: string;
};

/** The directory of the committed Developer ID provisioning profiles, each named by its bundle identifier. */
export const profiles = path.join(source.root, "packages/macos/profiles");

/** The prefix of the entitlements that only a provisioning profile can grant. */
const restricted = (key: string) =>
	key.startsWith("com.apple.developer.") ||
	key === "com.apple.application-identifier" ||
	key === "keychain-access-groups";

/** The Sparkle code inside the framework, signed before the framework, inside out, keeping the identifiers and entitlements that Sparkle gave them, as Xcode's export does. */
const sparkleCode = [
	"Contents/Frameworks/Sparkle.framework/Versions/B/XPCServices/Installer.xpc",
	"Contents/Frameworks/Sparkle.framework/Versions/B/XPCServices/Downloader.xpc",
	"Contents/Frameworks/Sparkle.framework/Versions/B/Autoupdate",
	"Contents/Frameworks/Sparkle.framework/Versions/B/Updater.app",
	"Contents/Frameworks/Sparkle.framework",
];

/** Check whether a profile's value of an entitlement grants a bundle's value, where a string that ends with an asterisk grants every string with its prefix, and a list grants the lists of the values that it grants. */
const grants = (granted: unknown, value: unknown): boolean => {
	if (Array.isArray(value)) {
		return value.every((item) =>
			Array.isArray(granted)
				? granted.some((grant) => grants(grant, item))
				: grants(granted, item),
		);
	}
	if (typeof granted === "string" && typeof value === "string") {
		return granted.endsWith("*")
			? value.startsWith(granted.slice(0, -1))
			: granted === value;
	}
	return granted !== undefined && granted === value;
};

/** Get the path of the committed provisioning profile of a bundle identifier. */
export const profilePath = (bundleId: string) =>
	path.join(profiles, `${bundleId}.provisionprofile`);

/** Decode a provisioning profile. */
export const readProfile = async (profile: string): Promise<Profile> => {
	const xml = await process_.text(["security", "cms", "-D", "-i", profile]);
	const extract = (key: string, format: "json" | "raw") =>
		process_.text(["plutil", "-extract", key, format, "-o", "-", "-"], {
			stdin: xml,
		});
	const certificates: Array<string> = [];
	for (let index = 0; ; index++) {
		const output = await process_.run(
			[
				"plutil",
				"-extract",
				`DeveloperCertificates.${index}`,
				"raw",
				"-o",
				"-",
				"-",
			],
			{ check: false, stderr: "capture", stdin: xml },
		);
		if (output.exitCode !== 0) {
			break;
		}
		const der = Buffer.from(output.stdout.trim(), "base64");
		certificates.push(
			createHash("sha1").update(der).digest("hex").toUpperCase(),
		);
	}
	const teams = JSON.parse(
		await extract("TeamIdentifier", "json"),
	) as Array<string>;
	const all = await process_.run(
		["plutil", "-extract", "ProvisionsAllDevices", "raw", "-o", "-", "-"],
		{ check: false, stderr: "capture", stdin: xml },
	);
	const output = {
		certificates,
		entitlements: JSON.parse(await extract("Entitlements", "json")) as Record<
			string,
			unknown
		>,
		expiration: new Date(await extract("ExpirationDate", "raw")),
		name: await extract("Name", "raw"),
		provisionsAllDevices: all.exitCode === 0 && all.stdout.trim() === "true",
		team: teams[0] ?? "",
	};

	return output;
};

/** Check that a profile is a Developer ID profile of the team that grants every restricted entitlement of a bundle, and, when given, that it allows the signing certificate. */
export const checkProfile = (
	profile: Profile,
	arg: {
		certificate?: string | undefined;
		entitlements: Record<string, unknown>;
		now: Date;
		team: string;
	},
) => {
	const problems: Array<string> = [];
	if (profile.team !== arg.team) {
		problems.push(`it is for the team ${profile.team}, not ${arg.team}`);
	}
	if (!profile.provisionsAllDevices) {
		problems.push("it is not a Developer ID profile");
	}
	if (profile.expiration.getTime() <= arg.now.getTime()) {
		problems.push(`it expired at ${profile.expiration.toISOString()}`);
	}
	if (
		arg.certificate !== undefined &&
		!profile.certificates.includes(arg.certificate)
	) {
		problems.push("it does not allow the Developer ID certificate");
	}
	for (const [key, value] of Object.entries(arg.entitlements)) {
		if (restricted(key) && !grants(profile.entitlements[key], value)) {
			problems.push(`it does not grant ${key}`);
		}
	}
	if (problems.length > 0) {
		throw new Error(
			`the provisioning profile ${profile.name} cannot sign: ${problems.join(", ")}`,
		);
	}
};

/** Write a bundle's entitlements from its source file, with the app group in place of its build setting, and with the keys that identify the bundle when it has a profile, as Xcode adds them. */
export const entitlements = async (
	sourcePath: string,
	identifiers: Identifiers,
	bundleId: string | undefined,
) => {
	let text = (await Bun.file(sourcePath).text()).replaceAll(
		"$(TANGRAM_APP_GROUP_IDENTIFIER)",
		identifiers.appGroup,
	);
	if (text.includes("$(")) {
		throw new Error(`unexpanded build settings in ${sourcePath}`);
	}
	if (bundleId !== undefined) {
		const keys = `\t<key>com.apple.application-identifier</key>\n\t<string>${identifiers.team}.${bundleId}</string>\n\t<key>com.apple.developer.team-identifier</key>\n\t<string>${identifiers.team}</string>\n`;
		const end = text.lastIndexOf("</dict>");
		if (end === -1) {
			throw new Error(`expected a dictionary in ${sourcePath}`);
		}
		text = text.slice(0, end) + keys + text.slice(end);
	}

	return text;
};

/** Read entitlements as JSON. */
export const parseEntitlements = async (text: string) => {
	const output = await process_.text(
		["plutil", "-convert", "json", "-o", "-", "-"],
		{ stdin: text },
	);
	const entitlements = JSON.parse(output) as Record<string, unknown>;

	return entitlements;
};

/** Sign the app with the Developer ID identity inside out, with the hardened runtime and a secure timestamp: Sparkle's code, the tangram executable, the file system extension with its provisioning profile embedded, and the app. Check that only the extension needs a profile, that its profile grants its restricted entitlements, and that every signature is the team's. */
export const sign = async (
	app: string,
	credentials: codesign.Credentials,
	identifiers: Identifiers,
	profile = profilePath(identifiers.fskitBundleId),
) => {
	const macos = path.join(source.root, "packages/macos");
	const extension = path.join(app, "Contents/Extensions/TangramFSKit.appex");
	await file.withPrivateDirectory(async (directory) => {
		// Write the entitlements of the app, the tangram executable, and the extension, and check that only the extension needs a profile.
		const write = async (name: string, text: string) => {
			const output = path.join(directory, name);
			await Bun.write(output, text);
			const parsed = await parseEntitlements(text);
			return { parsed, path: output };
		};
		const appEntitlements = await write(
			"app.entitlements",
			await entitlements(
				path.join(macos, "Tangram/Resources/Tangram.entitlements"),
				identifiers,
				undefined,
			),
		);
		const executableEntitlements = await write(
			"executable.entitlements",
			await entitlements(
				path.join(macos, "Tangram/Resources/TangramExecutable.entitlements"),
				identifiers,
				undefined,
			),
		);
		const extensionEntitlements = await write(
			"extension.entitlements",
			await entitlements(
				path.join(macos, "TangramFSKit/Resources/TangramFSKit.entitlements"),
				identifiers,
				identifiers.fskitBundleId,
			),
		);
		for (const { parsed } of [appEntitlements, executableEntitlements]) {
			const keys = Object.keys(parsed).filter(restricted);
			if (keys.length > 0) {
				throw new Error(
					`the app would need a provisioning profile for ${keys.join(", ")}`,
				);
			}
		}

		// Check the extension's profile, and embed it.
		checkProfile(await readProfile(profile), {
			certificate: credentials.identity,
			entitlements: extensionEntitlements.parsed,
			now: new Date(),
			team: identifiers.team,
		});
		await file.install(
			profile,
			path.join(extension, "Contents/embedded.provisionprofile"),
			0o644,
		);

		// Sign the code inside out.
		for (const code of sparkleCode) {
			await signCode(path.join(app, code), credentials, [
				"--preserve-metadata=identifier,entitlements",
			]);
		}
		await signCode(path.join(app, "Contents/Helpers/tangram"), credentials, [
			"--entitlements",
			executableEntitlements.path,
		]);
		await signCode(extension, credentials, [
			"--entitlements",
			extensionEntitlements.path,
		]);
		await signCode(app, credentials, ["--entitlements", appEntitlements.path]);
	});

	// Check the signatures.
	await process_.exec([
		"codesign",
		"--verify",
		"--deep",
		"--strict",
		"--verbose=2",
		app,
	]);
	for (const code of await nestedCode(app)) {
		const details = await process_.run(["codesign", "-dvv", code], {
			check: false,
			stderr: "capture",
		});
		if (
			details.exitCode !== 0 ||
			!details.stderr.includes(`TeamIdentifier=${identifiers.team}`)
		) {
			throw new Error(
				`${path.relative(app, code) || "the app"} is not signed by the team ${identifiers.team}`,
			);
		}
	}
};

/** Sign code with the Developer ID identity in the temporary keychain, the hardened runtime, and a secure timestamp. */
const signCode = async (
	code: string,
	credentials: codesign.Credentials,
	args: Array<string>,
) => {
	if (!(await file.exists(code))) {
		throw new Error(`expected code to sign at ${code}`);
	}
	await process_.exec([
		"codesign",
		"--force",
		"--sign",
		credentials.identity,
		"--keychain",
		credentials.keychain,
		"--options",
		"runtime",
		"--timestamp",
		...args,
		code,
	]);
};

/** List the app and the bundles and executables inside it that must carry its signature. */
const nestedCode = async (app: string) => {
	const output = [app];
	const entries = await fs.readdir(app, {
		recursive: true,
		withFileTypes: true,
	});
	for (const entry of entries) {
		const entryPath = path.join(entry.parentPath, entry.name);
		const relative = path.relative(app, entryPath);
		if (relative.includes("/Versions/Current/") || entry.isSymbolicLink()) {
			continue;
		}
		if (
			entry.isDirectory() &&
			/\.(app|appex|framework|xpc)$/.test(entry.name)
		) {
			output.push(entryPath);
		} else if (
			entry.isFile() &&
			/^Contents\/(Helpers|MacOS)\/[^/]+$/.test(relative)
		) {
			output.push(entryPath);
		}
	}

	return output;
};
