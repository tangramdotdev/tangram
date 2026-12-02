use ../../util/test.nu *

# Wait returns the oldest paused hit unless asked to wait for a later one.
let root_token = random chars
let remote = server spawn --name remote --config {
	advanced: { checkpoints: true },
	authentication: { root: { token: $root_token } },
}
let local = server spawn --name local --config {
	remotes: { default: { token: $root_token, url: $remote.url } },
}
let first = tg --url $local.url put --no-tokens 'tg.file("first")' | referent node
let second = tg --url $local.url put --no-tokens 'tg.file("second")' | referent node
let watch = checkpoint enable sync.request.response --url $remote.url --token $root_token

let first_push = job spawn {
	let id = job id
	tg --url $local.url push $first | complete | job send --tag $id 0
}
let first_hit = checkpoint wait $watch

let second_push = job spawn {
	let id = job id
	tg --url $local.url push $second | complete | job send --tag $id 0
}
let second_hit = checkpoint wait $watch --after $first_hit.hit
assert ($second_hit.hit > $first_hit.hit)
assert equal (checkpoint wait $watch) $first_hit

checkpoint continue $watch $first_hit.hit
assert equal (checkpoint wait $watch) $second_hit
checkpoint disable $watch
success (job recv --tag $first_push --timeout 10sec)
success (job recv --tag $second_push --timeout 10sec)
