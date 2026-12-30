use ../../util/test.nu *

let remote = server spawn --name remote
let source = server spawn --name source --config { remotes: { entries: { default: { url: $remote.url } } } }
let destination = server spawn --name destination --config { remotes: { entries: { default: { url: $remote.url } } } }
let id = tg --url $source.url put 'tg.file("hello")' | referent node
tg --url $source.url index
let push = tg --url $source.url --no-quiet push --eager --raw $id | complete
success $push
tg --url $remote.url index
let pull = tg --url $destination.url --no-quiet pull --eager --raw $id | complete
success $pull
for result in [$push $pull] {
	assert equal ($result.stdout | from json | get transferred.objects) 2
	assert ($result.stderr | str contains "info transferred 2 objects (50 B)") $result.stderr
}
let repeated = tg --url $source.url --no-quiet push --eager --raw $id | complete
success $repeated
assert equal ($repeated.stdout | from json | get skipped.objects) 2
assert ($repeated.stderr | str contains "info skipped 2 objects (50 B)") $repeated.stderr
let quiet = tg --url $source.url --quiet push --eager --raw $id | complete
success $quiet
assert equal $quiet.stderr ""
