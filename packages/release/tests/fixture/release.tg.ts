/** Stand in for packages/release/build.tg.ts with packaging builds whose outputs name their inputs. */
const text = async (release: tg.Directory) =>
	(await release.get("tangram").then(tg.File.expect)).text;

export const binary = (arg: {
	executable: tg.File;
	image?: boolean;
	provider?: tg.File;
	target: string;
}) =>
	tg.directory({
		tangram: arg.executable,
		...(arg.provider === undefined
			? {}
			: { "libtangram_vfs_provider.a": arg.provider }),
	});

export const tarball = async (arg: { release: tg.Directory }) =>
	tg.file(`tarball of ${await text(arg.release)}`);

const package_ = async (
	name: string,
	arg: { release: tg.Directory; target: string; version: string },
) =>
	tg.directory({
		[name]: tg.file(
			`${arg.target} ${arg.version} from ${await (await tarball(arg)).text}`,
		),
	});

export const deb = (arg: {
	release: tg.Directory;
	target: string;
	version: string;
}) =>
	package_(
		`tangram_${arg.version}_${arg.target.startsWith("aarch64") ? "arm64" : "amd64"}.deb`,
		arg,
	);

export const rpm = (arg: {
	release: tg.Directory;
	target: string;
	version: string;
}) => package_(`tangram-${arg.version}-1.${arg.target.split("-")[0]}.rpm`, arg);

export const apk = (arg: {
	release: tg.Directory;
	target: string;
	version: string;
}) => package_(`tangramdotdev-${arg.version}-r0.apk`, arg);

export const aur = (arg: {
	archives: Record<string, string>;
	version: string;
}) =>
	tg.directory({
		".SRCINFO": tg.file("srcinfo"),
		LICENSE: tg.file("license"),
		PKGBUILD: tg.file(JSON.stringify(arg)),
		"config.json": tg.file("config"),
		"tangram.install": tg.file("install"),
		"tangram.service": tg.file("service"),
		"tangram.sysusers": tg.file("sysusers"),
	});

const listing = async (directory: tg.Directory) => {
	const lines = [];
	for await (const [name, artifact] of directory) {
		lines.push(
			artifact instanceof tg.File
				? `${name}: ${await artifact.text}`
				: `${name}/`,
		);
	}
	return lines.join("\n");
};

const list = async (directory: tg.Directory) =>
	tg.file(await listing(directory));

export const test = async (arg: {
	apk?: tg.Directory;
	apt?: tg.Directory;
	image?: tg.File;
	rpm?: tg.Directory;
	tarball: tg.File;
	target: string;
}) => tg.file(`tested ${arg.target} from ${await arg.tarball.text}`);

export const repository = async (arg: {
	apk?: tg.Directory;
	apt?: tg.Directory;
	rpm?: tg.Directory;
}) => {
	const output: Record<string, tg.Unresolved<tg.Artifact>> = {};
	if (arg.apt !== undefined) {
		output.apt = tg.directory({
			Packages: list(arg.apt),
			"Packages.gz": list(arg.apt),
			Release: tg.file("release"),
		});
	}
	if (arg.rpm !== undefined) {
		const primary = await listing(arg.rpm);
		const name = `${(await tg.checksum(primary, "sha256")).slice(7)}-primary.xml`;
		const repomd = `<repomd><data type="primary"><location href="repodata/${name}"/></data></repomd>`;
		output.rpm = tg.directory({
			repodata: { "repomd.xml": tg.file(repomd), [name]: tg.file(primary) },
		});
	}
	if (arg.apk !== undefined) {
		const apk: Record<string, tg.Unresolved<tg.Artifact>> = {};
		for await (const [architecture, directory] of arg.apk) {
			apk[architecture] = tg.directory({
				"APKINDEX.tar.gz": list(tg.Directory.expect(directory)),
			});
		}
		output.apk = tg.directory(apk);
	}
	return tg.directory(output);
};
