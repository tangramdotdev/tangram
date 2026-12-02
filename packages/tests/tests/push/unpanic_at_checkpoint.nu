use ../../util/test.nu *

# Removing a checkpoint's panics lets the requests that hit the checkpoint succeed again.
let root_token = random chars
let remote = server spawn --name remote --config {
	advanced: { checkpoints: true },
	authentication: { root: { token: $root_token } },
}
let local = server spawn --name local --config {
	remotes: { default: { token: $root_token, url: $remote.url } },
}
let file = tg --url $local.url put --no-tokens 'tg.file("hello")' | referent node

tg --url $remote.url --token $root_token checkpoint panic sync.request.response
failure (tg --url $local.url push $file | complete)

tg --url $remote.url --token $root_token checkpoint unpanic sync.request.response
success (tg --url $local.url push $file | complete)
