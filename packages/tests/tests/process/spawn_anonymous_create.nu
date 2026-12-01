use ../../util/test.nu *

# An anonymous client creates a process on a server without billing.

let local = server spawn --config { authentication: { users: { providers: { insecure: true } } } }

# Run a command as an anonymous client.
let config = mktemp
{} | to json | save -f $config
let anonymous = {|command| with-env { TANGRAM_CONFIG: $config } { do $command | complete } }

let path = artifact { tangram.ts: 'export default function () { return "hello"; }' }
let output = do $anonymous { tg build $path }
success $output "an anonymous build should create a process"
snapshot ($output.stdout | str trim) '"hello"'
