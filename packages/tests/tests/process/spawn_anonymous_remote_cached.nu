use ../../util/test.nu *

# A server with no token for its remote gets a cache hit on the remote's public process and a cache miss on its private process.

let remote = server spawn --name remote --config { authentication: { users: { providers: { insecure: true } } } }
let alice = tg --url $remote.url login --raw --name alice | from json

# Alice builds a public process and a private process on the remote.
let public_path = artifact { tangram.ts: 'export default function () { return "public"; }' }
let public = tg --url $remote.url --token $alice.token build --detach --raw --public $public_path | from json
tg --url $remote.url --token $alice.token wait $public.process | ignore
let private_path = artifact { tangram.ts: 'export default function () { return "private"; }' }
let private = tg --url $remote.url --token $alice.token build --detach --raw $private_path | from json
tg --url $remote.url --token $alice.token wait $private.process | ignore
tg --url $remote.url --token $alice.token index

# A local server whose remote has no token.
let local = server spawn --name local --config { remotes: { entries: { default: { url: $remote.url } } } }

# A cache-only build of the public command gets the remote's public process.
let output = tg --url $local.url build --cached $public_path | complete
success $output "a cache-only build of the remote's public process should succeed"
snapshot ($output.stdout | str trim) '"public"'

# A cache-only build of the private command misses the cache rather than being refused.
let output = tg --url $local.url build --cached $private_path | complete
failure $output "a cache-only build of the remote's private process should miss the cache"
assert ($output.stderr | str contains 'failed to find a cached process') "a cache-only build of the remote's private process should report a cache miss"
