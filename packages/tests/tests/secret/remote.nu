use ../../util/test.nu *

# A server with a default remote creates, reads, writes, and deletes secrets on its remote, and a build on the server reads a secret from the remote when there is no local secret with its name.

let remote = server spawn --name remote
let local = server spawn --busybox --name local --config {
	remotes: { entries: { default: { url: $remote.url } } },
}

# Create the group and the secret through the local server, which creates them on the remote.
tg --url $local.url group create team
"s3cr3t" | tg --url $local.url secret create team/key | ignore
let checksum = $"sha256:("s3cr3t" | hash sha256)"
assert equal (tg --url $remote.url secret read team/key) "s3cr3t" "the secret should be created on the remote"
assert equal (tg --url $local.url secret read team/key) "s3cr3t" "the local server should read the secret from the remote"
assert equal (tg --url $local.url secret get --checksum $checksum team/key | from json | get specifier) "team/key" "the local server should get the secret from the remote"

# A build on the local server reads the secret from the remote.
let path = artifact {
	tangram.ts: ('
		import busybox from "busybox";
		const key = tg.secret("team/key", "' + $checksum + '");
		export default function () {
			return tg.build`printf "%s" "$KEY" > ${tg.output}`.env(tg.build(busybox)).env({ KEY: tg`${key}` });
		}
	'),
}
let output = tg --url $local.url build $path
assert equal (tg --url $local.url read $output) "s3cr3t" "a build should read the secret from the remote"

# Write and delete the secret through the local server.
"new" | tg --url $local.url secret write team/key | ignore
assert equal (tg --url $remote.url secret read team/key) "new" "the secret should be written on the remote"
tg --url $local.url secret delete team/key
failure (tg --url $remote.url secret get team/key | complete) "the secret should be deleted on the remote"
