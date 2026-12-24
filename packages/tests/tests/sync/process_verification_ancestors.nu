use ../../util/test.nu *

let token = random chars
let remote = server spawn --name remote --config {
	authentication: { root: { token: $token }, users: { providers: { insecure: true } } }
	verification: { permissions: { initial: false, final: false } }
}
let alice = tg --url $remote.url login --raw --name alice | from json
let bob = tg --url $remote.url login --raw --name bob | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } }
}

# Cache the subtree permission by granting it without reading either process as Alice.
let path = artifact { tangram.ts: 'export default function () { return tg.build(child); } export function child() { return 42; }' }
let parent = tg --url $remote.url --token $token build --detach $path | referent node
tg --url $remote.url --token $token wait $parent | ignore
tg --url $remote.url --token $token index
let child = tg --url $remote.url --token $token get $parent | from json | get children.0.process.node
tg --url $remote.url --token $token grant $alice.user.id process_subtree $parent | ignore
tg --url $remote.url --token $token index
tg --url $remote.url --token $alice.token grant $bob.user.id process_subtree $parent | ignore

# Only a verified parent path allows the source to send the child.
let pull = [pull --no-process-error-objects --no-process-output-objects]
failure (tg --url $local.url ...$pull $child | complete)
success (tg --url $local.url ...$pull $'($child)?ancestors[0]=($parent)' | complete)
assert equal (tg --url $local.url process get --local $child | from json | get exit) 0
