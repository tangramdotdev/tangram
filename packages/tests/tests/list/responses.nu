use ../../util/test.nu *

# The response cache stores filtered list responses and honors ttl overrides.

let remote = server spawn --cloud --name remote
let local = server spawn --name local --config {
	remotes: { entries: { default: { url: $remote.url } } }
}

let node = tg --url $remote.url put 'tg.file("contents")' | referent node
tg --url $remote.url tag -p foo/a $node

let initial = tg --url $local.url list --no-groups foo | from json
assert equal ($initial | get specifier) [foo/a]

tg --url $remote.url tag foo/b $node

let cached = tg --url $local.url list --no-groups foo | from json
assert equal ($cached | get specifier) [foo/a]

let fresh = tg --url $local.url list --no-groups --ttl 0 foo | from json
assert equal ($fresh | get specifier) [foo/a foo/b]
