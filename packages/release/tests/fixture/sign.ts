/** Stand in for src/sign.ts, which the fixture installs in its place: signing appends to each signed file and writes the public keys. */
import * as fs from "node:fs/promises";
import type * as real from "../../src/sign.ts";
import {
	apkName,
	gnuArchitectures,
	muslArchitectures,
	rpmName,
} from "../../src/target.ts";

const sign = async (file: string) => {
	await fs.writeFile(file, `${await fs.readFile(file, "utf8")} signed`);
};

export const signPackages: typeof real.signPackages = async (
	version,
	targets,
) => {
	for (const architecture of gnuArchitectures(targets)) {
		await sign(`release/rpm/${rpmName(version, architecture)}`);
		await Bun.write("release/rpm/RPM-GPG-KEY-tangram", "rpm key");
	}
	for (const architecture of muslArchitectures(targets)) {
		await sign(`release/apk/${architecture}/${apkName(version)}`);
		await Bun.write("release/apk/tangram-apk.rsa.pub", "apk key");
	}
};

export const signRepositories: typeof real.signRepositories = async (
	_version,
	targets,
) => {
	if (gnuArchitectures(targets).length > 0) {
		const release = await fs.readFile("release/apt/Release", "utf8");
		await Bun.write("release/apt/InRelease", `signed ${release}`);
		await Bun.write("release/apt/Release.gpg", `signature of ${release}`);
		await Bun.write("release/apt/tangram-apt.asc", "apt key");
		const repomd = await fs.readFile("release/rpm/repodata/repomd.xml", "utf8");
		await Bun.write(
			"release/rpm/repodata/repomd.xml.asc",
			`signature of ${repomd}`,
		);
	}
	for (const architecture of muslArchitectures(targets)) {
		await sign(`release/apk/${architecture}/APKINDEX.tar.gz`);
	}
};
