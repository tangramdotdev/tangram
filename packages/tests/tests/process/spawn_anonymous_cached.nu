use ../../util/test.nu *

# An anonymous cache-only spawn gets a cache hit on a public process and a cache miss on a private process.

let local = server spawn --config { authentication: { users: { providers: { insecure: true } } } }
let alice = tg login --verbose --name alice | from json

# Run a command as an anonymous client.
let config = mktemp
{} | to json | save -f $config
let anonymous = {|command| with-env { TANGRAM_CONFIG: $config } { do $command | complete } }

# Alice spawns a public process and a private process.
let public_path = artifact { tangram.ts: 'export default function () { return "public"; }' }
let public = tg --token $alice.token process spawn --sandbox --verbose --public $public_path | from json
tg --token $alice.token wait $public.process | ignore
let private_path = artifact { tangram.ts: 'export default function () { return "private"; }' }
let private = tg --token $alice.token process spawn --sandbox --verbose $private_path | from json
tg --token $alice.token wait $private.process | ignore
tg --token $alice.token index

# An anonymous cache-only spawn of the public command gets Alice's process.
let output = do $anonymous { tg process spawn --sandbox --cached=true --verbose $public_path }
success $output "an anonymous cache-only spawn of a public process should succeed"
let spawn = $output.stdout | from json
assert ($spawn.cached? | default false) "an anonymous cache-only spawn of a public process should be a cache hit"
assert equal $spawn.process $public.process "an anonymous cache-only spawn should get Alice's public process"

# An anonymous cache-only spawn of the private command misses the cache rather than being refused.
let output = do $anonymous { tg process spawn --sandbox --cached=true --verbose $private_path }
failure $output "an anonymous cache-only spawn of a private process should miss the cache"
assert ($output.stderr | str contains 'failed to find a cached process') "an anonymous cache-only spawn of a private process should report a cache miss"
