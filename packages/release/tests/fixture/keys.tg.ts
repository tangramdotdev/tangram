import * as abuild from "abuild" with {
	source: "../../../../../packages/packages/abuild.tg.ts",
};
import * as apkTools from "apk-tools" with {
	source: "../../../../../packages/packages/apk-tools.tg.ts",
};
import * as gnupg from "gnupg" with {
	source: "../../../../../packages/packages/gnupg.tg.ts",
};
import * as openssl from "openssl" with {
	source: "../../../../../packages/packages/openssl.tg.ts",
};
import * as rpmTools from "rpm" with {
	source: "../../../../../packages/packages/rpm.tg.ts",
};
import * as std from "std" with {
	source: "../../../../../packages/packages/std",
};

/** Generate throwaway keys for the signing tests, which are never cached: two unprotected OpenPGP keys, `openpgp` and `other`, as armored secret keys with their armored public keys and fingerprints, and two RSA keys for apk, `apk` and `other-apk`, as PKCS#8 PEM private keys with their public keys. */
export const keys = () =>
	std.build`
		set -eu
		umask 077
		mkdir -p ${tg.output}
		for name in openpgp other; do
			GNUPGHOME=$(mktemp -d "\${TMPDIR:-/tmp}/gnupg.XXXXXX")
			export GNUPGHOME
			printf 'agent-program %s\\n' "$(command -v gpg-agent)" > "$GNUPGHOME/gpg.conf"
			gpg --batch --no-tty --quiet --passphrase '' \\
				--quick-gen-key "Tangram Release Test $name <test@tangram.dev>" rsa2048 sign never
			fingerprint=$(gpg --batch --with-colons --list-secret-keys | awk -F: '/^fpr:/ { print $10; exit }')
			gpg --batch --armor --export-secret-keys "$fingerprint" > "${tg.output}/$name.asc"
			gpg --batch --armor --export "$fingerprint" > "${tg.output}/$name.pub"
			printf '%s' "$fingerprint" > "${tg.output}/$name.fingerprint"
			gpg-connect-agent --no-autostart killagent /bye > /dev/null 2>&1 || true
		done
		for name in apk other-apk; do
			openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out "${tg.output}/$name.rsa"
			openssl pkey -in "${tg.output}/$name.rsa" -pubout -out "${tg.output}/$name.rsa.pub"
		done
		chmod 644 ${tg.output}/*
	`
		.env(gnupg.build(), openssl.build())
		.cached(false)
		.then(tg.Directory.expect);

/** Build an unsigned rpm for the signing tests. */
export const rpm = () => {
	const spec = tg.file(`Name: hello
Version: 1.0.0
Release: 1
Summary: A test package
License: MIT
BuildArch: noarch

%description
A test package.

%files
`);
	return std.build`
		set -eu
		mkdir -p rpmbuild/tmp ${tg.output}
		rpmbuild --define "_topdir $PWD/rpmbuild" --define "_tmppath $PWD/rpmbuild/tmp" -bb ${spec}
		cp rpmbuild/RPMS/noarch/hello-1.0.0-1.noarch.rpm ${tg.output}/
	`
		.env(rpmTools.build())
		.then(tg.Directory.expect);
};

/** Build an unsigned apk for the signing tests, in a directory of architectures. */
export const apk = async () => {
	const package_ = await abuild
		.testPackage()
		.then((directory) => directory.get("hello-1.0.0-r0.apk"))
		.then(tg.File.expect);
	const output = await tg.directory({
		x86_64: tg.directory({ "hello-1.0.0-r0.apk": package_ }),
	});

	return output;
};

/** Build the unsigned index of the apk of the signing tests, in a directory of architectures. */
export const index = async () => {
	const packages = await apk();
	return std.build`
		set -eu
		mkdir -p repo ${tg.output}/x86_64
		cp ${packages}/x86_64/hello-1.0.0-r0.apk repo/
		cd repo
		apk --allow-untrusted --repositories-file /dev/null --keys-dir "$PWD" --arch x86_64 \
			index --no-warnings --output ${tg.output}/x86_64/APKINDEX.tar.gz ./hello-1.0.0-r0.apk
	`
		.env(apkTools.build())
		.then(tg.Directory.expect);
};
