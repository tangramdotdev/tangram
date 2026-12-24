use ../../util/test.nu *

# On a server with a default remote, a local secret shadows a remote secret with the same name, and a build reads the local secret.

let remote = server spawn --name remote
let local = server spawn --busybox --name local --config {
	remotes: { entries: { default: { url: $remote.url } } },
}

# Create the secret on the remote and locally with different values.
"remote" | tg --url $local.url secret create key | ignore
"local" | tg --url $local.url secret create --local key | ignore
let checksum = $"sha256:("local" | hash sha256)"
assert equal (tg --url $remote.url secret read --local key) "remote" "the remote secret should keep its value"

# Read and get the secret, which finds the local secret.
assert equal (tg --url $local.url secret read key) "local" "reading the secret should find the local secret"
failure (tg --url $local.url secret get --checksum $checksum -r key | complete) "the remote secret should not match the local checksum"
success (tg --url $local.url secret get --checksum $checksum key | complete) "getting the secret should find the local secret"

# A build reads the local secret.
let path = artifact {
	tangram.ts: ('
		import busybox from "busybox";
		const key = tg.secret("key", "' + $checksum + '");
		export default function () {
			return tg.build`printf "%s" "$KEY" > ${tg.output}`.env(tg.build(busybox)).env({ KEY: tg`${key}` });
		}
	'),
}
let output = tg --url $local.url build $path
assert equal (tg --url $local.url read $output) "local" "a build should read the local secret"
