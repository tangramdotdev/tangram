import { expect, test } from "bun:test";
import { parse } from "../src/args.ts";
import {
	checkProfile,
	entitlements,
	parseEntitlements,
} from "../src/bundle.ts";
import { appcastItem, homebrewFormulaText } from "../src/publish.ts";
import { encode, keys } from "../src/keys.ts";
import {
	appcastText,
	derivePublicKey,
	generateSeed,
	signaturePlaceholder,
	verifySignature,
} from "../src/sparkle.ts";
import { apkName, rpmName } from "../src/target.ts";
import { Artifact, Secret, serialize } from "../src/tg.ts";

test("the release takes the smoke stage and --allow-no-smoke, and rejects the old names", () => {
	const command = parse(["--stage", "smoke", "--allow-no-smoke"]);
	expect(command).toEqual({
		arg: {
			allowNoSmoke: true,
			buildNumber: undefined,
			retry: false,
			sign: true,
			stages: ["smoke"],
			targets: [],
			version: undefined,
		},
		kind: "release",
	});
	expect(() => parse(["--stage", "test"])).toThrow("expected --stage");
	expect(() => parse(["--untested"])).toThrow("unknown release argument");
});

test("the smoke command runs only the smoke stage", () => {
	const command = parse(["smoke", "--target", "x86_64-linux-gnu"]);
	expect(command.kind === "release" && command.arg.stages).toEqual(["smoke"]);
	expect(() => parse(["smoke", "--stage", "publish"])).toThrow(
		"the smoke command runs only the smoke stage",
	);
});

test("a build arg is written in Tangram's value syntax, with bare artifact IDs", () => {
	const value = serialize({
		archives: { x86_64: "abc" },
		missing: undefined,
		release: new Artifact("dir_01abc"),
		sourceDateEpoch: 1,
	});
	expect(value).toBe(
		'{"archives":{"x86_64":"abc"},"release":dir_01abc,"sourceDateEpoch":1}',
	);
});

test("package names follow each format's version rules", () => {
	expect(rpmName("1.0.0-rc.1", "x86_64")).toBe(
		"tangram-1.0.0~rc.1-1.x86_64.rpm",
	);
	expect(apkName("1.0.0-rc.1")).toBe("tangramdotdev-1.0.0_rc1-r0.apk");
	expect(apkName("1.0.0")).toBe("tangramdotdev-1.0.0-r0.apk");
});

test("the Sparkle public key is derived from the seed", () => {
	// Use the first test vector of RFC 8032.
	const seed = Buffer.from(
		"9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60",
		"hex",
	).toString("base64");
	const publicKey = Buffer.from(
		"d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a",
		"hex",
	).toString("base64");
	expect(derivePublicKey(seed)).toBe(publicKey);
	expect(Buffer.from(generateSeed(), "base64").length).toBe(32);
});

test("the Homebrew formula gets the version and the URL and checksum of each archive", () => {
	const formula = [
		"class Tangram < Formula",
		'  version "0.0.1"',
		...[
			"aarch64-darwin",
			"x86_64-darwin",
			"aarch64-linux",
			"x86_64-linux-gnu",
		].map(
			(name) =>
				`  url "https://example.com/old/tangram_${name}.tar.gz"\n    sha256 "old"`,
		),
		"end",
	].join("\n");
	const assets = Object.fromEntries(
		[
			"aarch64-darwin",
			"x86_64-darwin",
			"aarch64-linux-gnu",
			"x86_64-linux-gnu",
		].map((name) => [`tangram_${name}.tar.gz`, `sum-${name}`]),
	);
	const updated = homebrewFormulaText(formula, { assets, version: "1.2.3" });
	expect(updated).toContain('  version "1.2.3"');
	expect(updated).toContain(
		'  url "https://github.com/tangramdotdev/tangram/releases/download/v1.2.3/tangram_aarch64-linux-gnu.tar.gz"\n    sha256 "sum-aarch64-linux-gnu"',
	);
	expect(updated).not.toContain("old");
	expect(() =>
		homebrewFormulaText("class Tangram\nend", { assets, version: "1.2.3" }),
	).toThrow("expected one version");
});

test("the Sparkle appcast has one update with its build, version, and enclosure", () => {
	const signature = "A".repeat(86);
	const appcast = `<?xml version="1.0" encoding="utf-8"?>
<rss xmlns:sparkle="http://www.andymatuschak.org/xml-namespaces/sparkle" version="2.0">
	<channel>
		<title>Tangram</title>
		<item>
			<title>1.2.3</title>
			<sparkle:version>7</sparkle:version>
			<sparkle:shortVersionString>1.2.3</sparkle:shortVersionString>
			<enclosure url="https://pkgs.tangram.dev/stable/macos/builds/7/Tangram.dmg" length="42" type="application/octet-stream" sparkle:edSignature="c2lnbmF0dXJl"/>
		</item>
	</channel>
</rss>
<!-- sparkle-signatures:
edSignature: ${signature}==
length: 100
-->
`;
	expect(appcastItem(appcast)).toEqual({
		build: 7,
		enclosure: {
			edSignature: "c2lnbmF0dXJl",
			length: "42",
			url: "https://pkgs.tangram.dev/stable/macos/builds/7/Tangram.dmg",
		},
		shortVersionString: "1.2.3",
	});
	expect(() => appcastItem(appcast.replace(signature, "short"))).toThrow(
		"missing its feed signature",
	);
	expect(() =>
		appcastItem(appcast.replace("</item>", "</item><item></item>")),
	).toThrow("expected one update");
});

test("a key's secret holds a text key without its trailing line ending, and a binary key in base64", () => {
	const text = new TextEncoder().encode(
		"-----BEGIN KEY-----\nabc\n-----END KEY-----\n",
	);
	expect(encode(keys.apt, text)).toBe(
		"-----BEGIN KEY-----\nabc\n-----END KEY-----",
	);
	const binary = new Uint8Array([0, 255, 128, 10]);
	expect(Buffer.from(encode(keys.developerId, binary), "base64")).toEqual(
		Buffer.from(binary),
	);
	expect(() => encode(keys.apt, new Uint8Array([0xff, 0xfe]))).toThrow(
		"is not UTF-8 text",
	);
	expect(() => encode(keys.apt, new TextEncoder().encode("\n"))).toThrow(
		"is empty",
	);
});

test("a secret is a build arg with its specifier and checksum", () => {
	const checksum = `sha256:${"0".repeat(64)}`;
	expect(serialize({ key: new Secret("release/apt", checksum) })).toBe(
		`{"key":tg.secret("release/apt","${checksum}")}`,
	);
	expect(() => new Secret("apt", checksum)).toThrow(
		"expected a secret specifier",
	);
	expect(() => new Secret("release/apt", "sha256:short")).toThrow(
		"expected the SHA-256 checksum",
	);
});

test("the unsigned appcast describes one update with a placeholder for its signature, which the publisher reads once it is signed", () => {
	const text = appcastText({
		build: "7",
		date: new Date(0),
		length: 42,
		minimumSystemVersion: "15.0",
		url: "https://pkgs.tangram.dev/stable/macos/builds/7/Tangram.dmg",
		version: "1.2.3",
	});
	expect(text.split(signaturePlaceholder)).toHaveLength(2);
	const signed = `${text.replace(signaturePlaceholder, "c2lnbmF0dXJl")}<!-- sparkle-signatures:\nedSignature: ${"A".repeat(86)}==\nlength: 100\n-->\n`;
	expect(appcastItem(signed)).toEqual({
		build: 7,
		enclosure: {
			edSignature: "c2lnbmF0dXJl",
			length: "42",
			url: "https://pkgs.tangram.dev/stable/macos/builds/7/Tangram.dmg",
		},
		shortVersionString: "1.2.3",
	});
	expect(() =>
		appcastText({
			build: "7",
			date: new Date(0),
			length: 42,
			minimumSystemVersion: "15.0",
			url: 'https://example.com/a"b',
			version: "1.2.3",
		}),
	).toThrow("unexpected characters");
});

test("a Sparkle signature verifies against the public key of the seed that made it, and not against another", async () => {
	const { createPrivateKey, sign } = await import("node:crypto");
	const seed = generateSeed();
	const privateKey = createPrivateKey({
		format: "der",
		key: Buffer.concat([
			Buffer.from("302e020100300506032b657004220420", "hex"),
			Buffer.from(seed, "base64"),
		]),
		type: "pkcs8",
	});
	const data = new TextEncoder().encode("disk image");
	const signature = sign(null, data, privateKey).toString("base64");
	expect(verifySignature(derivePublicKey(seed), data, signature)).toBe(true);
	expect(
		verifySignature(derivePublicKey(generateSeed()), data, signature),
	).toBe(false);
});

test.skipIf(process.platform !== "darwin")(
	"the file system extension's entitlements name the bundle and the team, and need a Developer ID profile of the team that grants them and allows the certificate, which plutil reads on macOS",
	async () => {
		const identifiers = {
			appBundleId: "dev.tangram.Tangram",
			appGroup: "TEAM123456.dev.tangram",
			fskitBundleId: "dev.tangram.Tangram.fskit",
			team: "TEAM123456",
		};
		const extension = await parseEntitlements(
			await entitlements(
				`${import.meta.dir}/../../macos/TangramFSKit/Resources/TangramFSKit.entitlements`,
				identifiers,
				identifiers.fskitBundleId,
			),
		);
		expect(extension["com.apple.application-identifier"]).toBe(
			"TEAM123456.dev.tangram.Tangram.fskit",
		);
		expect(extension["com.apple.developer.team-identifier"]).toBe("TEAM123456");
		expect(extension["com.apple.developer.fskit.fsmodule"]).toBe(true);
		expect(extension["com.apple.security.application-groups"]).toEqual([
			"TEAM123456.dev.tangram",
		]);
		const profile = {
			certificates: ["CERT"],
			entitlements: {
				"com.apple.application-identifier":
					"TEAM123456.dev.tangram.Tangram.fskit",
				"com.apple.developer.fskit.fsmodule": true,
				"com.apple.developer.team-identifier": "TEAM123456",
				"keychain-access-groups": ["TEAM123456.*"],
			},
			expiration: new Date("2040-01-01T00:00:00Z"),
			name: "Tangram FSKit Developer ID",
			provisionsAllDevices: true,
			team: "TEAM123456",
		};
		const arg = {
			certificate: "CERT",
			entitlements: extension,
			now: new Date("2030-01-01T00:00:00Z"),
			team: "TEAM123456",
		};
		checkProfile(profile, arg);
		expect(() =>
			checkProfile(profile, { ...arg, certificate: "OTHER" }),
		).toThrow("does not allow the Developer ID certificate");
		expect(() =>
			checkProfile(
				{
					...profile,
					entitlements: {
						...profile.entitlements,
						"com.apple.developer.fskit.fsmodule": undefined,
					},
				},
				arg,
			),
		).toThrow("does not grant com.apple.developer.fskit.fsmodule");
		expect(() =>
			checkProfile({ ...profile, provisionsAllDevices: false }, arg),
		).toThrow("is not a Developer ID profile");
		expect(() =>
			checkProfile(profile, { ...arg, now: new Date("2041-01-01T00:00:00Z") }),
		).toThrow("expired");
		const app = await parseEntitlements(
			await entitlements(
				`${import.meta.dir}/../../macos/Tangram/Resources/Tangram.entitlements`,
				identifiers,
				undefined,
			),
		);
		expect(
			Object.keys(app).filter((key) => key.startsWith("com.apple.developer.")),
		).toEqual([]);
	},
);
