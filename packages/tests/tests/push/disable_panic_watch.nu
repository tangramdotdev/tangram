use ../../util/test.nu *

# Disabling a panic watch leaves other matching panic watches active.
let root_token = random chars
let remote = server spawn --name remote --config {
	advanced: { checkpoints: true },
	authentication: { root: { token: $root_token } },
}
let local = server spawn --name local --config {
	remotes: { default: { token: $root_token, url: $remote.url } },
}
let file = tg --url $local.url put --no-tokens 'tg.file("hello")' | referent node

let first = tg --url $remote.url --token $root_token checkpoint enable --panic sync.request.response | from json | get watch
let second = tg --url $remote.url --token $root_token checkpoint enable --panic sync.request.response | from json | get watch
failure (tg --url $local.url push $file | complete)

tg --url $remote.url --token $root_token checkpoint disable sync.request.response $first
failure (tg --url $local.url push $file | complete)

tg --url $remote.url --token $root_token checkpoint disable sync.request.response $second
success (tg --url $local.url push $file | complete)
