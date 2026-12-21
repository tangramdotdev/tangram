use ../../util/test.nu *

# A single tag put on a checked-in artifact can be listed and retrieved with tg list and tg tag get.

let local = server spawn

# Write the artifact to a temp.
let path = artifact 'test'

# Check in.
let id = tg checkin $path | referent node

# Put tag.
let pattern = "test"
tg tag put $pattern $id

# List tags.
let list_output = tg list --no-groups
let list = $list_output | from json
snapshot --normalize --name list $list_output

# Both entry commands project all columns while raw responses keep the referent.
let expected = tg list --no-groups --columns id,parent,specifier,target --json | from json
assert equal $expected.0.id $list.0.node.node
assert equal (tg list --no-groups --all-columns --json | from json) $expected
assert equal (tg match --no-groups $pattern --all-columns --json | from json) $expected
assert equal (tg match --no-groups $pattern --raw | from json | get items) $list

# Get the tag.
let output = with-env { TANGRAM_QUIET: "false" } { tg tag get $pattern | complete }
success $output
let tag = $output.stdout | from json
assert equal $tag.target.id $id
assert equal $tag.target.kind object
assert equal $tag.name test
assert equal $tag.specifier test
assert (($tag | get --optional location) == null) "tag get should not print a location to stdout"
assert equal ($output.stderr | lines | length) 1 "tag get should print the location"

# Project the deleted entries from the response.
let deleted = tg tag delete $pattern --columns specifier,id --json | from json
assert equal $deleted [{specifier: $pattern, id: $tag.id}]
