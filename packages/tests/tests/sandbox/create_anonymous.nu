use ../../util/test.nu *

# An anonymous client creates a sandbox on a server with anonymous ownership, and the sandbox is public, so the anonymous creator and any other client can use it.

let local = server spawn --config { authentication: { anonymous_ownership: true, users: { providers: { insecure: true } } } }
let alice = tg login --verbose --name alice | from json

# Run a command as an anonymous client.
let config = mktemp
{} | to json | save -f $config
let anonymous = {|command| with-env { TANGRAM_CONFIG: $config } { do $command | complete } }

# An anonymous client creates a sandbox.
let output = do $anonymous { tg sandbox create --no-tokens --no-network }
success $output 'an anonymous client should create a sandbox'
let sandbox = $output.stdout | referent node

# The anonymous creator and an authenticated client can get the sandbox.
success (do $anonymous { tg sandbox get $sandbox }) 'the anonymous creator should get its sandbox'
success (tg --token $alice.token sandbox get $sandbox | complete) 'another client should get the public sandbox'

# The anonymous creator destroys the sandbox.
success (do $anonymous { tg sandbox destroy $sandbox }) 'the anonymous creator should destroy its sandbox'
