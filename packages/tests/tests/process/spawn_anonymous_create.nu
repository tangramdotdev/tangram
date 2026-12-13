use ../../util/test.nu *

# An anonymous client creates a process on a server with anonymous ownership, and can get the process afterwards.

let local = server spawn --config { authentication: { anonymous_ownership: true, users: { providers: { insecure: true } } } }

# Run a command as an anonymous client.
let config = mktemp
{} | to json | save -f $config
let anonymous = {|command| with-env { TANGRAM_CONFIG: $config } { do $command | complete } }

let path = artifact { tangram.ts: 'export default function () { return "hello"; }' }
let output = do $anonymous { tg build $path }
success $output 'an anonymous build should create a process'
snapshot ($output.stdout | str trim) '"hello"'

# The anonymous creator can get the process that it created.
let output = do $anonymous { tg build --detach --verbose --cached=false $path }
success $output 'an anonymous detached build should create a process'
let process = $output.stdout | from json | get process
success (do $anonymous { tg wait $process }) 'the anonymous creator should wait on its process'
success (do $anonymous { tg get $process }) 'the anonymous creator should get its process'

# The anonymous creator and an authenticated client can get the sandbox of the process, which is public.
let alice = tg login --verbose --name alice | from json
let output = do $anonymous { tg process get $process }
success $output 'the anonymous creator should get its process data'
let sandbox = $output.stdout | from json | get sandbox
success (do $anonymous { tg sandbox get $sandbox }) 'the anonymous creator should get the sandbox of its process'
success (tg --token $alice.token sandbox get $sandbox | complete) 'another client should get the public sandbox'
