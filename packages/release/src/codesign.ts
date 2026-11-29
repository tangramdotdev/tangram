import * as fs from "node:fs/promises";
import * as path from "node:path";
import * as file from "./file.ts";
import * as process_ from "./process.ts";
import * as source from "./source.ts";
import { binaryName, type Target } from "./target.ts";
import { warn } from "./task.ts";
import * as tg from "./tg.ts";

/** The variables that enable Developer ID signing and notarization. Each one holds a path, and the files stay outside the Tangram store. TANGRAM_APPLE_P12 names a .p12 file with the Developer ID Application certificate and its private key, TANGRAM_APPLE_P12_PASSWORD_FILE names a file that contains the password of the .p12 file, and TANGRAM_APPLE_API_KEY names an App Store Connect API key JSON file, as written by `rcodesign encode-app-store-connect-api-key`. */
export const variables = [
	"TANGRAM_APPLE_P12",
	"TANGRAM_APPLE_P12_PASSWORD_FILE",
	"TANGRAM_APPLE_API_KEY",
] as const;

/** Sign the copies of macOS release binaries named tangram_<target> in a directory with a Developer ID certificate, and notarize them, when the signing variables are set. */
export const sign = async (directory: string, targets: Array<Target>) => {
	if (targets.length === 0) {
		return;
	}
	const binaries = targets.map((target) =>
		path.resolve(directory, binaryName(target)),
	);
	for (const binary of binaries) {
		if (!(await file.isFile(binary))) {
			throw new Error(`expected a staged executable at ${binary}`);
		}
	}

	// Require all of the signing variables or none of them.
	const set = variables.filter((name) => (process.env[name] ?? "") !== "");
	if (set.length === 0) {
		warn(
			`The macOS release binaries are not Developer ID signed or notarized. Set ${variables.join(", ")} to sign and notarize them.`,
		);
		return;
	}
	const missing = variables.filter((name) => !set.includes(name));
	if (missing.length > 0) {
		throw new Error(
			`the signing variables are only partially set, so set ${missing.join(", ")} as well or unset all of them`,
		);
	}
	for (const name of variables) {
		if (!(await file.isFile(process.env[name]!))) {
			throw new Error(`the file named by ${name} does not exist`);
		}
	}
	const files = {
		apiKey: path.resolve(process.env.TANGRAM_APPLE_API_KEY!),
		entitlements: path.resolve("packages/release/tangram.entitlements"),
		p12: path.resolve(process.env.TANGRAM_APPLE_P12!),
		p12Password: path.resolve(process.env.TANGRAM_APPLE_P12_PASSWORD_FILE!),
	};

	// Sign and notarize the binaries in a temporary directory.
	try {
		await file.withTemporaryDirectory(
			"release",
			".sign.",
			async (temporary) => {
				await signBinaries(binaries, path.resolve(temporary), files);
			},
		);
	} catch (error) {
		const message = error instanceof Error ? error.message : String(error);
		throw new Error(
			`failed to sign and notarize the macOS release binaries: ${message}`,
			{ cause: error },
		);
	}
};

const signBinaries = async (
	binaries: Array<string>,
	temporary: string,
	files: {
		apiKey: string;
		entitlements: string;
		p12: string;
		p12Password: string;
	},
) => {
	// Check out the Linux or macOS rcodesign from std, which build.tg.ts already depends on.
	const workspace = path.resolve(
		source.root,
		"../packages/packages/std/wrap/workspace.tg.ts",
	);
	const rcodesign = path.join(temporary, "rcodesign");
	warn("==> Checking out rcodesign");
	await tg.buildCheckout(workspace, "rcodesign", undefined, rcodesign);
	await fs.chmod(rcodesign, 0o755);

	for (const staged of binaries) {
		const name = path.basename(staged);
		const directory = path.join(temporary, name);
		await fs.mkdir(directory);
		const binary = path.join(directory, "tangram");
		await file.install(staged, binary, 0o755);

		// Sign a copy of the binary with the hardened runtime.
		warn(`==> Signing ${name}`);
		await process_.exec([
			rcodesign,
			"sign",
			"--code-signature-flags",
			"runtime",
			"--entitlements-xml-file",
			files.entitlements,
			"--for-notarization",
			"--p12-file",
			files.p12,
			"--p12-password-file",
			files.p12Password,
			binary,
		]);

		// Notarize the binary in a zip file, because the notary service does not accept a bare executable. A bare executable cannot be stapled, so Gatekeeper checks the ticket online.
		warn(`==> Notarizing ${name}`);
		const zip = path.join(temporary, `${name}.zip`);
		await process_.exec(["zip", "-j", "-q", "-X", zip, binary]);
		await process_.exec([
			rcodesign,
			"notary-submit",
			"--api-key-file",
			files.apiKey,
			"--wait",
			zip,
		]);

		// Replace the staged binary with the signed copy.
		await fs.rename(binary, staged);
		warn(`==> Signed and notarized ${name}`);
	}
};
