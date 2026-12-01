import { expect, test } from "bun:test";
import { parse } from "../src/args.ts";
import { appcastItem, homebrewFormulaText } from "../src/publish.ts";
import { derivePublicKey, generateSeed } from "../src/sparkle.ts";
import { apkName, rpmName } from "../src/target.ts";
import { Artifact, serialize } from "../src/tg.ts";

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
