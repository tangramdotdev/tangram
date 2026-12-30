use ../../util/test.nu *

# Both regions share the tag, but only east stores its target.
let instance = instance --cloud --primary-region east --regions [{ name: east } { name: west }]
let east = server spawn --instance $instance --region east --url (instance region url $instance east) --name east
let file = tg put 'tg.file("east")' | referent node
tg tag put -p builds/latest $file
"east" | tg secret create key | ignore
tg index
let west = server spawn --instance $instance --region west --url (instance region url $instance west) --name west
tg index

# Read the tag without fetching its target, which is only in east.
for case in [
	{ location: 'local(west)', source: 'local(west)' }
	{ location: 'local(east)', source: 'local(east)' }
	{ location: 'local(east,west)', source: 'local(west)' }
] {
	let location = $case.location
	let items = tg list --location $location builds | from json
	assert equal ($items | get specifier) [builds/latest]
	assert equal ($items | get location) [$case.source]
	let matches = tg match --location $location 'builds/*' | from json
	assert equal ($matches | get specifier) [builds/latest]
	assert equal ($matches | get location) [$case.source]
}
tg group get --location 'local(east)' builds | ignore
let tag = tg tag get --location 'local(east)' builds/latest | from json
assert equal $tag.target.id $file
assert equal (tg resolve --location 'local(east)' 'builds/latest?follow=true' | referent node) $file
assert equal (tg resolve --location 'local(east)' $"($tag.id)?follow=true" | referent node) $file
assert equal (tg get --location 'local(east)' $tag.id | from json | get target.id) $file
assert equal (tg secret read --location 'local(east)' key) east
tg secret get --location 'local(east)' key | ignore

# The remote receives the request in west and forwards east-only reads to east.
let client = server spawn --name client --config {
	remotes: { entries: { default: { url: $west.url } } }
}
failure (tg get --local builds/latest | complete)
for case in [
	{ location: 'remote(east)', source: 'remote(east)' }
	{ location: 'remote(west,east)', source: 'remote(west)' }
] {
	let location = $case.location
	assert equal (tg list --location $location builds | from json | get location) [$case.source]
	assert equal (tg match --location $location 'builds/*' | from json | get location) [$case.source]
	assert equal (tg get --location $location builds/latest | from json | get target.id) $file
}

# Following the tag fetches its target in the selected region.
failure (tg get --location 'remote(west)' 'builds/latest?follow=true' | complete)
let expected = tg --url $east.url get --location 'local(east)' $file
assert equal (tg get --location 'remote(east)' 'builds/latest?follow=true') $expected

# An unavailable selected region cannot be replaced by the receiving region.
server stop $east
failure (tg --url $west.url list --location 'local(east)' builds | complete)
failure (tg --url $west.url match --location 'local(east)' 'builds/*' | complete)
failure (tg --url $west.url tag get --location 'local(east)' builds/latest | complete)
failure (tg --url $west.url secret read --location 'local(east)' key | complete)
assert equal (tg --url $west.url tag get --location 'local(west)' builds/latest | from json | get target.id) $file
