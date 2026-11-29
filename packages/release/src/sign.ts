import * as fs from "node:fs/promises";
import * as path from "node:path";
import * as file from "./file.ts";
import * as keys from "./keys.ts";
import * as process_ from "./process.ts";
import {
	apkName,
	gnuArchitectures,
	muslArchitectures,
	rpmName,
	type Target,
} from "./target.ts";
import { info } from "./task.ts";

/** The fingerprint of the apt signing key. */
const aptSigner = "B72ACC957E596BD26E230BF4784E2D0DCDEE589D";

/** The fingerprint of the rpm signing key. */
const rpmSigner = "B3CA52A3BA90E5CAA2DCC9D6FDA2058ADB64981D";

/** The container image that signs rpm packages and metadata. */
const rpmImage = `FROM fedora:45
RUN dnf -qy --setopt=install_weak_deps=False install rpm-sign gnupg2 && dnf clean all
`;

/** The container image that signs apk packages and indexes. */
const apkImage = `FROM alpine:3.22
RUN apk add --no-cache abuild tar
`;

/** Import the rpm signing key in the container. */
const rpmKey = `
export GNUPGHOME=$(mktemp -d)
gpg --batch --import /signing-key
`;

/** Check the apk signing key against the committed public key in the container. */
const apkKey = `
umask 077
work=$(mktemp -d)
cp /signing-key "$work/key"
openssl pkey -in "$work/key" -pubout -out "$work/tangram-apk.rsa.pub"
cmp "$work/tangram-apk.rsa.pub" /repo/tangram-apk.rsa.pub
apk_repo() {
	apk --repositories-file /dev/null --keys-dir /repo --arch "$arch" "$@"
}
`;

type Signer = (repository: string, secrets: string) => Promise<void>;

/** Sign the rpm and apk packages of the targets in release/, which the repository metadata then covers. */
export const signPackages = async (version: string, targets: Array<Target>) => {
	const gnu = gnuArchitectures(targets);
	const musl = muslArchitectures(targets);
	await sign("packages", {
		rpm: {
			files: gnu.map((architecture) => `rpm/${rpmName(version, architecture)}`),
			signer: signRpmPackages,
		},
		apk: {
			files: musl.map(
				(architecture) => `apk/${architecture}/${apkName(version)}`,
			),
			signer: signApkPackages,
		},
	});
};

/** Sign the repository metadata in release/ that was generated over the signed packages of the targets. */
export const signRepositories = async (
	version: string,
	targets: Array<Target>,
) => {
	const gnu = gnuArchitectures(targets);
	const musl = muslArchitectures(targets);
	await sign("repositories", {
		apt: {
			files: gnu.length > 0 ? ["apt/Release"] : [],
			signer: signAptRelease,
		},
		rpm: {
			files: gnu.length > 0 ? ["rpm/repodata/repomd.xml"] : [],
			signer: signRpmMetadata,
		},
		apk: {
			files: musl.map((architecture) => `apk/${architecture}/APKINDEX.tar.gz`),
			signer: signApkIndex,
		},
	});
};

/** Sign copies of the files of each repository in a staging directory, and then place the signed files in release/, the packages before the indexes and their signatures. */
const sign = async (
	action: string,
	repositories: Record<string, { files: Array<string>; signer: Signer }>,
) => {
	if (Object.values(repositories).every(({ files }) => files.length === 0)) {
		return;
	}
	const release = path.resolve("release");
	await keys.withSigningDirectory(async (secrets) => {
		await file.withTemporaryDirectory(release, ".signing-", async (staging) => {
			// Sign a copy of each repository's files.
			for (const [name, { files, signer }] of Object.entries(repositories)) {
				if (files.length === 0) {
					continue;
				}
				for (const relative of files) {
					const destination = path.join(staging, relative);
					await fs.mkdir(path.dirname(destination), { recursive: true });
					await fs.cp(path.join(release, relative), destination, {
						preserveTimestamps: true,
					});
				}
				info(`Signing the ${name.toUpperCase()} ${action}.`);
				await signer(path.join(staging, name), secrets);
			}

			// Place the verified packages before the indexes and their signatures.
			const outputs = (await walk(staging)).sort(
				(a, b) => Number(!isPackage(a)) - Number(!isPackage(b)),
			);
			for (const output of outputs) {
				const destination = path.join(release, path.relative(staging, output));
				await fs.mkdir(path.dirname(destination), { recursive: true });
				await fs.rename(output, destination);
			}
		});
	});
};

/** Run a shell script in a container built from a Dockerfile, without network access, with the repository mounted at /repo, and with the signing key mounted read-only at /signing-key. */
const container = async (
	dockerfile: string,
	repository: string,
	script: string,
	key: string,
) => {
	const image = await process_.text(["docker", "build", "--quiet", "-"], {
		stdin: dockerfile,
	});
	await process_.exec([
		"docker",
		"run",
		"--rm",
		"--network=none",
		"--user",
		`${process.getuid!()}:${process.getgid!()}`,
		"--volume",
		`${repository}:/repo`,
		"--workdir",
		"/repo",
		"--volume",
		`${key}:/signing-key:ro`,
		"--tmpfs",
		"/tmp",
		image,
		"sh",
		"-ec",
		script,
	]);
};

/** Sign the apt Release file as InRelease with the apt signing key, and verify the signature against the committed public key. */
const signAptRelease: Signer = async (repository, secrets) => {
	const key = await keys.download(secrets, "apt.asc");
	const publicKey = path.join(keys.publicKeys, "tangram-apt.asc");
	const home = path.join(secrets, "gnupg");
	await fs.mkdir(home, { mode: 0o700 });
	const gpg = ["gpg", "--homedir", home, "--batch", "--no-tty"];
	const keyring = path.join(secrets, "apt-public.gpg");
	try {
		await process_.exec([...gpg, "--import", key]);
		await process_.exec([
			...gpg,
			"--digest-algo",
			"SHA256",
			"--local-user",
			`${aptSigner}!`,
			"--output",
			path.join(repository, "InRelease"),
			"--clearsign",
			path.join(repository, "Release"),
		]);
		await process_.exec([...gpg, "--output", keyring, "--dearmor", publicKey]);
		await process_.exec([
			"gpgv",
			"--homedir",
			home,
			"--keyring",
			keyring,
			path.join(repository, "InRelease"),
		]);
	} finally {
		await process_.run(["gpgconf", "--homedir", home, "--kill", "gpg-agent"], {
			check: false,
		});
	}
	await fs.copyFile(publicKey, path.join(repository, path.basename(publicKey)));
};

/** Sign the rpm packages, and verify them against the committed public key. */
const signRpmPackages: Signer = async (repository, secrets) => {
	const key = await keys.download(secrets, "rpm.asc");
	const publicKey = path.join(keys.publicKeys, "RPM-GPG-KEY-tangram");
	await fs.copyFile(publicKey, path.join(repository, path.basename(publicKey)));
	const script = `${rpmKey}
rpmsign --define '_openpgp_sign gpg' --define '_gpg_digest_algo sha256' \\
	--define '_openpgp_sign_id ${rpmSigner}!' --resign --rpmv4 ./*.rpm
rpmkeys --dbpath "$GNUPGHOME/rpmdb" --import RPM-GPG-KEY-tangram
rpmkeys --dbpath "$GNUPGHOME/rpmdb" --checksig ./*.rpm
`;
	await container(rpmImage, repository, script, key);
};

/** Sign the rpm repository metadata with a detached signature, and verify it against the committed public key. */
const signRpmMetadata: Signer = async (repository, secrets) => {
	const key = await keys.download(secrets, "rpm.asc");
	const publicKey = path.join(keys.publicKeys, "RPM-GPG-KEY-tangram");
	await fs.copyFile(publicKey, path.join(repository, path.basename(publicKey)));
	const script = `${rpmKey}
gpg --batch --local-user ${rpmSigner}! --digest-algo SHA256 --armor \\
	--detach-sign repodata/repomd.xml
verify=$(mktemp -d)
gpg --homedir "$verify" --batch --import RPM-GPG-KEY-tangram
gpg --homedir "$verify" --batch --status-fd 1 --verify \\
	repodata/repomd.xml.asc repodata/repomd.xml |
	grep -q '^\\[GNUPG:\\] VALIDSIG ${rpmSigner} '
`;
	await container(rpmImage, repository, script, key);
};

/** Sign the apk packages of each architecture, and verify them against the committed public key. */
const signApkPackages: Signer = async (repository, secrets) => {
	const key = await keys.download(secrets, "apk.rsa");
	const publicKey = path.join(keys.publicKeys, "tangram-apk.rsa.pub");
	await fs.copyFile(publicKey, path.join(repository, path.basename(publicKey)));
	const script = `${apkKey}
for architecture in /repo/*/; do
	for package in "$architecture"*.apk; do
		(
			cd "$work"
			abuild-gzsplit < "$package"
			abuild-sign -t RSA256 -k key -p tangram-apk.rsa.pub control.tar.gz
			cat control.tar.gz data.tar.gz > "$package"
		)
	done
	cd "$architecture"
	arch=$(basename "$architecture")
	apk_repo verify ./*.apk
done
`;
	await container(apkImage, repository, script, key);
};

/** Sign the APKINDEX of each architecture, and verify it against the committed public key. */
const signApkIndex: Signer = async (repository, secrets) => {
	const key = await keys.download(secrets, "apk.rsa");
	const publicKey = path.join(keys.publicKeys, "tangram-apk.rsa.pub");
	await fs.copyFile(publicKey, path.join(repository, path.basename(publicKey)));
	const script = `${apkKey}
for architecture in /repo/*/; do
	cd "$architecture"
	arch=$(basename "$architecture")
	abuild-sign -t RSA256 -k "$work/key" -p tangram-apk.rsa.pub APKINDEX.tar.gz
	apk_repo --repository /repo search --exact tangramdotdev |
		grep -q '^tangramdotdev-'
done
`;
	await container(apkImage, repository, script, key);
};

const isPackage = (file: string) =>
	[".deb", ".rpm", ".apk"].includes(path.extname(file));

/** List the files in a directory tree. */
const walk = async (directory: string): Promise<Array<string>> => {
	const entries = await fs.readdir(directory, {
		recursive: true,
		withFileTypes: true,
	});
	return entries
		.filter((entry) => entry.isFile())
		.map((entry) => path.join(entry.parentPath, entry.name));
};
