use ../../util/test.nu *

# Read a local process whose log blob is available only on a remote.
let remote = server spawn --name remote
let local = server spawn --name local --config {
	remotes: { entries: { default: { url: $remote.url } } },
}
let source = server spawn --name source --config {
	remotes: { entries: { default: { url: $local.url }, logs: { url: $remote.url } } },
}

# Push the process and its log to different servers.
let path = artifact { tangram.ts: 'export default () => { console.log("hello"); };' }
let process = tg --url $source.url build --detach $path | referent node
tg --url $source.url wait $process | ignore
let log = tg --url $source.url get $process | from json | get log
tg --url $source.url push --eager $process
tg --url $source.url push --eager --remote=logs $log
tg --url $local.url index
tg --url $remote.url index

let output = timeout 30s tg --url $local.url process stdio read --no-timeout --streams stdout $process | complete
success $output
assert equal $output.stdout "hello\n"
