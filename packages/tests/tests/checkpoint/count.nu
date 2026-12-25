use ../../util/test.nu *

# A counting watch counts the matching hits of a checkpoint without pausing them.
let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token } },
}
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $root_token, url: $remote.url } } },
}
let first = tg --url $local.url put 'tg.file("first")' | referent node
let second = tg --url $local.url put 'tg.file("second")' | referent node
let watch = checkpoint watch sync.request.response --count --url $remote.url --token $root_token
let unmatched = checkpoint watch sync.request.response --count --params { key: value } --url $remote.url --token $root_token
assert equal (checkpoint count $watch) 0

# Each push completes while the watch counts its hits.
success (tg --url $local.url push $first | complete)
assert equal (checkpoint wait $watch) { kind: count, count: (checkpoint count $watch) }
success (tg --url $local.url push $second | complete)
let output = checkpoint wait $watch --count 2
let table = tg --url $remote.url --token $root_token checkpoint wait --table sync.request.response ($watch.watch | into string)
let fields = $table | lines | where {str starts-with "│"} | each {split row "│" | get 1 | str trim} | compact --empty
assert equal $fields [Count Kind]
assert ($output.count >= 2)
assert equal (checkpoint count $watch) $output.count
assert equal (checkpoint count $unmatched) 0

# A count that has not been reached times out.
let count = $output.count + 1
let output = tg --url $remote.url --token $root_token checkpoint wait --timeout 1ms --count ($count | into string) sync.request.response ($watch.watch | into string) | complete
failure $output
assert ($output.stderr | str contains 'timed out waiting for the checkpoint hit') $output.stderr
checkpoint unwatch $watch
checkpoint unwatch $unmatched
