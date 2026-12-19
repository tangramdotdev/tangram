use ../../util/test.nu *

# Only a reader of the ancestor can select, list and follow its private descendants.

let local = server spawn --config { authentication: { users: { providers: { insecure: true } } } }
let alice = tg --url $local.url login --verbose --name alice | from json
let bob = tg --url $local.url login --verbose --name bob | from json
let path = artifact 'contents'
let artifact = tg --url $local.url --token $alice.token checkin $path | referent node
tg --url $local.url --token $alice.token group create private | ignore
tg --url $local.url --token $alice.token group create private/1.0.0 | ignore
tg --url $local.url --token $alice.token tag private/1.0.0/latest $artifact
tg --url $local.url index --database

let reference = 'private/^1'
failure (tg --url $local.url --token $bob.token get $reference | complete)
let version = tg --url $local.url --token $alice.token get $reference | from json
assert equal $version.specifier private/1.0.0

let children = tg --url $local.url --token $alice.token list $reference | from json
assert equal ($children | get specifier) [private/1.0.0/latest]

let reference = 'private/^1?follow=true'
let output = tg --url $local.url --token $alice.token get $reference | complete
assert equal $output.exit_code 0
assert ($output.stdout | str starts-with 'tg.file(')
