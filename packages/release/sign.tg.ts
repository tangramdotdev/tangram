import * as abuild from "abuild" with {
	source: "../../../packages/packages/abuild.tg.ts",
};
import * as apkTools from "apk-tools" with {
	source: "../../../packages/packages/apk-tools.tg.ts",
};
import * as gnupg from "gnupg" with {
	source: "../../../packages/packages/gnupg.tg.ts",
};
import * as openssl from "openssl" with {
	source: "../../../packages/packages/openssl.tg.ts",
};
import * as rpmTools from "rpm" with {
	source: "../../../packages/packages/rpm.tg.ts",
};
import * as std from "std" with { source: "../../../packages/packages/std" };

import apkPublicKey from "./keys/tangram-apk.rsa.pub" with { type: "file" };
import aptPublicKey from "./keys/tangram-apt.asc" with { type: "file" };
import rpmPublicKey from "./keys/RPM-GPG-KEY-tangram" with { type: "file" };
import { signaturePlaceholder } from "./sparkle.tg.ts";

/**
 * The signing builds of the release. Each one reads its key from a Tangram secret in its environment, runs without network access, and is never cached, because a signature embeds the time that it was made. The scripts never trace their commands, so that no key is printed.
 */

/** The fingerprint of the apt signing key. */
export const aptSigner = "B72ACC957E596BD26E230BF4784E2D0DCDEE589D";

/** The fingerprint of the rpm signing key. */
export const rpmSigner = "B3CA52A3BA90E5CAA2DCC9D6FDA2058ADB64981D";

/** The arg of an OpenPGP signing build: the secret that holds the unprotected armored secret key, the fingerprint of the key that signs, and the committed public key that verifies the signatures. Tests pass a throwaway key with its own fingerprint and public key. */
export type OpenpgpArg = {
	key: tg.Secret;
	publicKey?: tg.File | undefined;
	signer?: string | undefined;
};

/** The arg of an apk signing build: the secret that holds the PKCS#8 PEM private key, and the committed public key, whose name names the key in every signature. */
export type ApkArg = {
	key: tg.Secret;
	publicKey?: tg.File | undefined;
};

/** Date the apt Release file at the publication time, which no hash in the file covers, sign it as InRelease and as the detached Release.gpg, and verify both against the public key. The output holds the dated Release file, the signatures, and the public key. */
export const apt = async (
	arg: OpenpgpArg & { release: tg.File; time: number },
) => {
	const signer = fingerprint(arg.signer ?? aptSigner);
	const publicKey = arg.publicKey ?? aptPublicKey;
	const time = publicationTime(arg.time);
	const output = await std.build`
		${gnupgFunctions}
		gnupg_import
		cp ${arg.release} Release
		chmod u+w Release
		grep -q '^Date: ' Release
		date=$(LC_ALL=C date -u -d "@$PUBLICATION_TIME" '+%a, %d %b %Y %H:%M:%S +0000')
		sed -i "s/^Date: .*/Date: $date/" Release
		gpg --batch --no-tty --digest-algo SHA256 --local-user ${signer}! --output InRelease --clearsign Release
		gpg --batch --no-tty --digest-algo SHA256 --local-user ${signer}! --armor --output Release.gpg --detach-sign Release
		gnupg_verify ${publicKey} ${signer} InRelease
		gnupg_verify ${publicKey} ${signer} Release.gpg Release
		mkdir -p ${tg.output}
		cp Release InRelease Release.gpg ${tg.output}/
		cp ${publicKey} ${tg.output}/tangram-apt.asc
	`
		.env(gnupg.build(), {
			PUBLICATION_TIME: `${time}`,
			SIGNING_KEY: arg.key,
		})
		.cached(false)
		.named("sign apt")
		.then(tg.Directory.expect);

	return output;
};

/** Sign the rpm packages in a directory with `rpmsign`, and verify that the key with the fingerprint signed each one with `rpmkeys` and the public key. The output holds the signed packages and the public key. */
export const rpmPackages = async (
	arg: OpenpgpArg & { packages: tg.Directory },
) => {
	const signer = fingerprint(arg.signer ?? rpmSigner);
	const publicKey = arg.publicKey ?? rpmPublicKey;
	const output = await std.build`
		${gnupgFunctions}
		gnupg_import
		mkdir -p ${tg.output}
		cp ${arg.packages}/*.rpm ${tg.output}/
		chmod u+w ${tg.output}/*.rpm
		rpmsign \\
			--define "_openpgp_sign gpg" \\
			--define "__gpg $(command -v gpg)" \\
			--define "_gpg_digest_algo sha256" \\
			--define "_openpgp_sign_id ${signer}!" \\
			--resign --rpmv4 ${tg.output}/*.rpm
		rpmkeys --dbpath "$PWD/rpmdb" --import ${publicKey}
		for package in ${tg.output}/*.rpm; do
			rpmkeys --dbpath "$PWD/rpmdb" --checksig --verbose "$package" > checksig
			grep -qi "signature, key fingerprint: ${signer}: OK" checksig
			if grep -q "NOT OK" checksig; then
				exit 1
			fi
		done
		cp ${publicKey} ${tg.output}/RPM-GPG-KEY-tangram
	`
		.env(gnupg.build(), rpmTools.build(), { SIGNING_KEY: arg.key })
		.cached(false)
		.named("sign rpm packages")
		.then(tg.Directory.expect);

	return output;
};

/** Set the revision of the rpm repository's `repomd.xml` and the timestamps of its data to the publication time in seconds, which only `repomd.xml` holds, sign it with a detached armored signature, and verify it against the public key. The output holds the revised `repodata/repomd.xml`, its signature at `repodata/repomd.xml.asc`, and the public key. */
export const rpmMetadata = async (
	arg: OpenpgpArg & { repomd: tg.File; time: number },
) => {
	const signer = fingerprint(arg.signer ?? rpmSigner);
	const publicKey = arg.publicKey ?? rpmPublicKey;
	const time = publicationTime(arg.time);
	const output = await std.build`
		${gnupgFunctions}
		gnupg_import
		cp ${arg.repomd} repomd.xml
		chmod u+w repomd.xml
		grep -q '<revision>[0-9]*</revision>' repomd.xml
		sed -i -e "s|<revision>[0-9]*</revision>|<revision>$PUBLICATION_TIME</revision>|" \\
			-e "s|<timestamp>[0-9]*</timestamp>|<timestamp>$PUBLICATION_TIME</timestamp>|g" repomd.xml
		gpg --batch --no-tty --digest-algo SHA256 --local-user ${signer}! --armor --output repomd.xml.asc --detach-sign repomd.xml
		gnupg_verify ${publicKey} ${signer} repomd.xml.asc repomd.xml
		mkdir -p ${tg.output}/repodata
		cp repomd.xml repomd.xml.asc ${tg.output}/repodata/
		cp ${publicKey} ${tg.output}/RPM-GPG-KEY-tangram
	`
		.env(gnupg.build(), {
			PUBLICATION_TIME: `${time}`,
			SIGNING_KEY: arg.key,
		})
		.cached(false)
		.named("sign rpm metadata")
		.then(tg.Directory.expect);

	return output;
};

/** Sign the apk packages in a directory of architectures as `abuild-sign` does, by prepending a signature of each package's control stream, and verify them against the public key with `apk verify`. The output holds the signed packages of each architecture and the public key. */
export const apkPackages = async (arg: ApkArg & { packages: tg.Directory }) => {
	const publicKey = arg.publicKey ?? apkPublicKey;
	const output = await std.build`
		${apkFunctions(publicKey)}
		for directory in ${arg.packages}/*/; do
			architecture=$(basename "$directory")
			mkdir -p "${tg.output}/$architecture"
			for package in "$directory"*.apk; do
				name=$(basename "$package")
				rm -rf split
				mkdir split
				(
					cd split
					abuild-gzsplit < "$package"
					apk_sign control.tar.gz
					cat control.tar.gz data.tar.gz > "${tg.output}/$architecture/$name"
				)
			done
			(
				cd "${tg.output}/$architecture"
				apk_repository "$architecture" verify ./*.apk
			)
		done
		cp ${publicKey} ${tg.output}/tangram-apk.rsa.pub
	`
		.env(abuild.build(), apkTools.build(), openssl.build(), {
			SIGNING_KEY: arg.key,
		})
		.cached(false)
		.named("sign apk packages")
		.then(tg.Directory.expect);

	return output;
};

/** Sign the APKINDEX of each architecture in a directory of architectures as `abuild-sign` does, and check that `apk` trusts the signed index and finds the package in it. The output holds the signed index of each architecture. */
export const apkIndex = async (
	arg: ApkArg & { indexes: tg.Directory; packageName?: string | undefined },
) => {
	const publicKey = arg.publicKey ?? apkPublicKey;
	const packageName = arg.packageName ?? "tangramdotdev";
	if (!/^[0-9A-Za-z._+-]+$/.test(packageName)) {
		throw new Error("expected an apk package name");
	}
	const output = await std.build`
		${apkFunctions(publicKey)}
		mkdir repository
		for directory in ${arg.indexes}/*/; do
			architecture=$(basename "$directory")
			mkdir -p "repository/$architecture" "${tg.output}/$architecture"
			cp "$directory/APKINDEX.tar.gz" "repository/$architecture/APKINDEX.tar.gz"
			chmod u+w "repository/$architecture/APKINDEX.tar.gz"
			(
				cd "repository/$architecture"
				apk_sign APKINDEX.tar.gz
			)
			apk_repository "$architecture" --repository "$PWD/repository" search --exact ${packageName} > search
			grep -q '^${packageName}-' search
			cp "repository/$architecture/APKINDEX.tar.gz" "${tg.output}/$architecture/APKINDEX.tar.gz"
		done
	`
		.env(abuild.build(), apkTools.build(), openssl.build(), {
			SIGNING_KEY: arg.key,
		})
		.cached(false)
		.named("sign apk indexes")
		.then(tg.Directory.expect);

	return output;
};

/** Check that a value is a publication time in seconds since the epoch. */
const publicationTime = (value: number) => {
	if (!Number.isSafeInteger(value) || value <= 0) {
		throw new Error("expected a publication time in seconds");
	}
	return value;
};

/** Check that a value is the fingerprint of an OpenPGP key, which the scripts take as a word. */
const fingerprint = (value: string) => {
	if (!/^[0-9A-F]{40}$/.test(value)) {
		throw new Error("expected the fingerprint of an OpenPGP key");
	}
	return value;
};

/** The release of Sparkle whose `sign_update` signs the macOS update, which is the release that `packages/macos/project.yml` builds the app with. */
const sparkleRelease = {
	checksum:
		"sha256:1a856d2a9edb8e628de88121d7be04cf0e2167f8641650b78fca00b14244cf27",
	url: "https://github.com/sparkle-project/Sparkle/releases/download/2.10.1/Sparkle-2.10.1.tar.xz",
} as const;

/** Sign the macOS disk image with Sparkle's `sign_update` and the Ed25519 seed in the secret, with only the bootstrap utilities, put the signature in the appcast in place of its placeholder, sign the appcast as a feed, and verify both signatures. The output is the signed appcast. */
export const sparkle = async (arg: {
	appcast: string;
	dmg: tg.File;
	key: tg.Secret;
}) => {
	if (arg.appcast.split(signaturePlaceholder).length !== 2) {
		throw new Error("expected one signature placeholder in the appcast");
	}
	const tools = await tg
		.download(sparkleRelease.url, sparkleRelease.checksum, { mode: "extract" })
		.then(tg.Directory.expect);
	const appcast = await tg.file(arg.appcast);
	const output = await tg
		.build(
			std.sh({ bootstrap: true })`
		umask 077
		sign_update=${tools}/bin/sign_update
		signature=$(printf '%s\n' "$SIGNING_KEY" | "$sign_update" --ed-key-file - -p ${arg.dmg})
		case $signature in
			*[!A-Za-z0-9+/=]* | "")
				echo "sign_update printed an invalid signature" >&2
				exit 1
				;;
		esac
		sed "s|${signaturePlaceholder}|$signature|" ${appcast} > appcast.xml
		printf '%s\n' "$SIGNING_KEY" | "$sign_update" --ed-key-file - appcast.xml > /dev/null
		printf '%s\n' "$SIGNING_KEY" | "$sign_update" --verify --ed-key-file - ${arg.dmg} "$signature"
		printf '%s\n' "$SIGNING_KEY" | "$sign_update" --verify --ed-key-file - appcast.xml
		cp appcast.xml ${tg.output}
	`,
		)
		.env({ SIGNING_KEY: arg.key })
		.cached(false)
		.named("sign sparkle")
		.then(tg.File.expect);

	return output;
};

/** The shell functions of the OpenPGP signing builds. Neither gpg nor rpmsign reads SOURCE_DATE_EPOCH, which std sets for reproducible builds, so each signature carries the time that it was made. `gnupg_import` imports the secret key from SIGNING_KEY into a temporary home, which is removed and whose agent stops when the script exits, so that the key does not outlive a build that runs on the host, and `gnupg_verify <public key> <fingerprint> <signature> [<file>]` verifies a signature in a separate home that holds only the public key, and checks that the key with the fingerprint made it. */
const gnupgFunctions = `
	set -eu
	umask 077
	gnupg_home() {
		home=$(mktemp -d "\${TMPDIR:-/tmp}/gnupg.XXXXXX")
		printf 'agent-program %s\\n' "$(command -v gpg-agent)" > "$home/gpg.conf"
		echo "$home"
	}
	gnupg_import() {
		GNUPGHOME=$(gnupg_home)
		export GNUPGHOME
		trap 'gpg-connect-agent --no-autostart killagent /bye > /dev/null 2>&1 || true; rm -rf "$GNUPGHOME"' EXIT
		printf '%s\\n' "$SIGNING_KEY" | gpg --batch --no-tty --quiet --import
		unset SIGNING_KEY
	}
	gnupg_verify() {
		key=$1
		fingerprint=$2
		shift 2
		verify=$(gnupg_home)
		gpg --homedir "$verify" --batch --no-tty --quiet --import "$key"
		gpg --homedir "$verify" --batch --no-tty --status-fd 1 --verify "$@" 2>/dev/null > "$verify/status"
		grep -q "^\\[GNUPG:\\] VALIDSIG $fingerprint " "$verify/status"
		rm -rf "$verify"
	}
`;

/** The shell functions of the apk signing builds. `apk_sign <file>` prepends a signature of a gzip stream as \`abuild-sign -t RSA256\` does, after checking the key from SIGNING_KEY against the public key, and `apk_repository <architecture> <args>` runs apk with the public key as its only trusted key. */
const apkFunctions = (publicKey: tg.File) => tg`
	set -eu
	umask 077
	keys=$PWD/keys
	mkdir "$keys"
	cp ${publicKey} "$keys/tangram-apk.rsa.pub"
	printf '%s\\n' "$SIGNING_KEY" > "$keys/private.pem"
	unset SIGNING_KEY
	openssl pkey -in "$keys/private.pem" -pubout -out "$keys/derived.pub"
	if ! cmp -s "$keys/derived.pub" "$keys/tangram-apk.rsa.pub"; then
		echo "the apk signing key does not match the public key" >&2
		exit 1
	fi
	rm "$keys/derived.pub"
	cut_tar() {
		abuild-tar --cut "$@"
		cat >/dev/null
	}
	apk_sign() {
		signature=.SIGN.RSA256.tangram-apk.rsa.pub
		openssl dgst -sha256 -sign "$keys/private.pem" -out "$signature" "$1"
		tar --format=ustar --owner=0 --group=0 --numeric-owner -cf - "$signature" | cut_tar | gzip -9n > signature.tar.gz
		cat signature.tar.gz "$1" > signed
		rm "$signature" signature.tar.gz
		chmod 644 signed
		mv signed "$1"
	}
	apk_repository() {
		architecture=$1
		shift
		trusted=$(mktemp -d)
		cp "$keys/tangram-apk.rsa.pub" "$trusted/"
		apk --repositories-file /dev/null --keys-dir "$trusted" --arch "$architecture" "$@"
	}
`;
