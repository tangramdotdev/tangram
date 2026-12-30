use ../../util/test.nu *

# Neither a direct spawn nor an attach should upload the command's executable on a cache-only miss.
let remote = server spawn --name remote
let local = server spawn --name local --config {
	remotes: { entries: { default: { url: $remote.url } } }
	runner: { push_concurrency: 1 }
}
let file = tg --url $local.url put 'tg.file("local only")' | referent node
let host = current_host
let command = tg --url $local.url put ('tg.command({"executable":{"artifact":' + $file + '},"host":"' + $host + '"})') | referent node

# Look up the command directly and through the CLI.
let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
let arg = { cached: true, command: $command, location: remote, sandbox: {}, stderr: 'null', stdin: 'null', stdout: 'null' } | to json --raw
let events = http post --raw --headers { Accept: 'text/event-stream', 'Content-Type': 'application/json' } --unix-socket $socket http://localhost/processes/spawn $arg
assert ($events | str contains 'event: output') $events
assert ($events | str contains 'data: null') $events
let output = tg --url $local.url process spawn --cached --sandbox --no-tty --remote $command | complete
failure $output
assert ($output.stderr | str contains 'failed to find a cached process') $output.stderr

# A later remote build with one push worker waits for any earlier command pushes to finish.
let path = artifact { tangram.ts: 'export default () => "done";' }
assert equal (tg --url $local.url build --remote $path | from json) done
failure (tg --url $remote.url get $file | complete) "the executable should remain local"
