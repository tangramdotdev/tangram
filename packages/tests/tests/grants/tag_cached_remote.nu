use ../../util/test.nu *

let remote = server spawn --name remote --now '2026-01-01T00:00:00Z' --config {
	authentication: { root: { token: (random chars) }, users: { providers: { insecure: true } } }
	object: { permission_ttl: 60 }
	verification: { permissions: { searches: false, cache: { ttl: 60, named_ttl: 60 } } }
}
let alice = tg --url $remote.url login --raw --name alice | from json
let bob = tg --url $remote.url login --raw --name bob | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { url: $remote.url, token: $bob.token } } }
}
let file = tg --url $remote.url --token $alice.token put 'tg.file("fallback")' | referent node
tg --url $remote.url --token $alice.token tag put fallback $file --public
let root = tg --url $remote.url --token $alice.token put 'tg.directory({ "first": tg.file("hello"), "second": tg.file("world"), "third": tg.file("private") })' | referent node
tg --url $remote.url --token $alice.token tag put example $root --public
tg --url $remote.url --token $alice.token index

# Cache only the tag, then follow it without refreshing Bob's permissions on the remote.
tg --url $local.url tag get fallback | ignore
advance_time $remote 2min
let target = tg --url $local.url resolve --cached 'fallback?follow=true'
assert equal ($target | referent node) $file
failure (tg --url $remote.url --token $bob.token object get $file | complete)
assert equal (tg --url $local.url read $target) fallback

# Cache the resolution locally and let the remote forget Bob's permissions.
let reference = tg --url $local.url resolve 'example?follow=true'
assert equal ($reference | referent node) $root
advance_time $remote 2min
failure (tg --url $remote.url --token $bob.token object get $root | complete)
assert equal (tg --url $local.url read 'example?get=first') hello

# Resolve the next file before expiry so reading it cannot warm the remote by reading the directory again.
let second = tg --url $local.url resolve 'example?follow=true&get=second'
advance_time $remote 2min
failure (tg --url $remote.url --token $bob.token object get ($second | referent node) | complete)
assert equal (tg --url $local.url read $second) world

# A cached resolution must not grant access to the old subtree after the tag moves.
let replacement = tg --url $remote.url --token $alice.token put 'tg.directory({})' | referent node
tg --url $remote.url --token $alice.token tag put --force example $replacement --public
tg --url $remote.url --token $alice.token index
advance_time $remote 2min
assert equal (tg --url $local.url resolve --cached 'example?follow=true' | referent node) $root
failure (tg --url $local.url read 'example?get=third' | complete)
