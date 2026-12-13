use ../../util/test.nu *

# A cached build returns an environment whose directories are already local but whose executable is remote.
let root_token = random chars
let remote = server spawn --name remote --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	verification: { permissions: { initial: false, final: false } },
}
let alice = tg --url $remote.url login --verbose --name alice | from json
let local = server spawn --name local --config { remotes: { default: { url: $remote.url } } }
let path = artifact {
	tangram.ts: '
		export default function () {
			const jq = tg.file("#!/bin/sh\necho jq", { executable: true });
			return tg.directory({ bin: tg.directory({ jq }) });
		}
	',
}
let output = tg --url $remote.url --token $alice.token build --public $path | str trim
tg --url $remote.url --token $alice.token index

# Store the two directories without their executable before reusing the remote build.
let bin = tg --url $remote.url --token $alice.token object children $output | from json | first
for directory in [$output $bin] {
	tg --url $remote.url --token $root_token get --bytes $directory | tg --url $local.url put --bytes --kind dir | ignore
}
tg --url $local.url index
let cached = tg --url $local.url build --cached $path | str trim
assert equal ($cached | referent node) ($output | referent node)

# Running the cached output must fetch the executable without an explicit pull or checkout.
let result = tg --url $local.url run $cached --executable bin/jq | complete
success $result
assert equal ($result.stdout | str trim) 'jq'
