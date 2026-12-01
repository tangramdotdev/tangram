use ../../util/test.nu *

# An anonymous client creates a sandbox on a server without billing.

let local = server spawn --config { authentication: { users: { providers: { insecure: true } } } }

# Run a command as an anonymous client.
let config = mktemp
{} | to json | save -f $config
let anonymous = {|command| with-env { TANGRAM_CONFIG: $config } { do $command | complete } }

let output = do $anonymous { tg sandbox create --no-tokens --no-network }
success $output 'an anonymous client should create a sandbox'
assert ($output.stdout | referent node | str starts-with 'sbx_') 'the output should identify the sandbox'
