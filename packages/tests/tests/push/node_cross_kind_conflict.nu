use ../../util/test.nu *

# A node cannot replace a different kind at the same specifier without force.

let remote_destination = server spawn --cloud --name remote-destination --config {
	authentication: { users: { providers: { insecure: true } } }
}
let alice = tg --url $remote_destination.url login --verbose --name alice | from json
let bob = tg --url $remote_destination.url login --verbose --name bob | from json

tg --url $remote_destination.url --token $alice.token group create parent | ignore
let node = tg --url $remote_destination.url --token $alice.token put --no-tokens 'tg.file("secret")' | referent node
tg --url $remote_destination.url --token $alice.token tag put parent/child $node
let tag = tg --url $remote_destination.url --token $alice.token tag get parent/child | from json
tg --url $remote_destination.url --token $alice.token grant $bob.user.id read parent | ignore
tg --url $remote_destination.url --token $alice.token grant $bob.user.id write parent/child | ignore
tg --url $remote_destination.url index --database

let local_source = server spawn --name local-source --config {
	remotes: { default: { token: $bob.token, url: $remote_destination.url } }
}
tg --url $local_source.url pull parent
let group = tg --url $local_source.url group create --local parent/child | from json
assert not equal $group.id $tag.id

let output = tg --url $local_source.url push --ancestors=missing parent/child | complete
failure $output "a group must not replace a tag at the same specifier"
assert ($output.stderr | str contains "the specifier is already in use")
success (tg --url $remote_destination.url --token $alice.token tag get $tag.id | complete)

let output = tg --url $local_source.url push --force --ancestors=missing parent/child | complete
failure $output "tag write without parent write should not authorize a cross-kind replacement"
assert ($output.stderr | str contains "unauthorized")

tg --url $remote_destination.url --token $alice.token grant $bob.user.id write parent | ignore
tg --url $remote_destination.url index --database
let output = tg --url $local_source.url push --ancestors=missing parent/child | complete
failure $output "parent write must not authorize replacing a tag with a group"
assert ($output.stderr | str contains "the specifier is already in use")
assert equal (
	tg --url $remote_destination.url --token $alice.token tag get parent/child | from json | get id
) $tag.id
success (tg --url $remote_destination.url --token $alice.token tag get $tag.id | complete)

tg --url $local_source.url push --force --ancestors=missing parent/child
tg --url $remote_destination.url index --database
assert equal (
	tg --url $remote_destination.url --token $bob.token group get parent/child | from json | get id
) $group.id
failure (
	tg --url $remote_destination.url --token $alice.token tag get $tag.id | complete
) "the conflicting tag should be deleted"
