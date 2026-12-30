use ../../util/test.nu *

let remote = server spawn --name remote
let source = server spawn --name source --config { remotes: { entries: { default: { url: $remote.url } } } }
let destination = server spawn --name destination --config { remotes: { entries: { default: { url: $remote.url } } } }
let id = tg --url $source.url put 'tg.file("hello")' | referent node
tg --url $source.url index
let push = tg --url $source.url --verbose push --eager --raw $id | complete
success $push
tg --url $remote.url index
let pull = tg --url $destination.url --verbose pull --eager --raw $id | complete
success $pull
for result in [$push $pull] {
	assert equal ($result.stdout | from json | columns | sort) [skipped transferred]
	assert not ($result.stderr | str contains $id)
	assert equal ($result.stdout | from json | get transferred.objects) 2
	assert ($result.stderr | str contains "info transferred 2 objects (50 B)") $result.stderr
}
let repeated = tg --url $source.url --verbose push --eager --raw $id | complete
success $repeated
assert equal ($repeated.stdout | from json | get skipped.objects) 2
assert ($repeated.stderr | str contains "info skipped 2 objects (50 B)") $repeated.stderr
let silent_push = tg --url $source.url push --no-quiet --eager $id | complete
let silent_pull = tg --url $destination.url pull --no-quiet --eager $id | complete
for result in [$silent_push $silent_pull] {
	success $result
	assert equal $result.stdout ""
	assert equal $result.stderr ""
}
let verbose = tg --url $source.url push -v --eager $id | complete
success $verbose
assert equal $verbose.stdout ""
assert not ($verbose.stderr | str contains $id)
assert ($verbose.stderr | str contains "info skipped") $verbose.stderr
let quiet = tg --url $source.url --quiet push --eager --raw $id | complete
success $quiet
assert equal $quiet.stderr ""
