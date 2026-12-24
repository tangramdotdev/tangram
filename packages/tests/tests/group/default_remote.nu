use ../../util/test.nu *

# A server with a default remote creates groups on the remote by default and locally when the local location is selected.
let remote = server spawn --name remote
let local = server spawn --name local --config {
	remotes: { entries: { default: { url: $remote.url } } },
}

# Create a group without a location, which creates it on the remote.
let group = tg group create foo | from json
assert equal (tg --url $remote.url group get --local foo | from json).id $group.id "the group should be created on the remote"
failure (tg group get --local foo | complete) "the group should not be created locally"

# Create a group with the local location, which creates it locally.
let local_group = tg group create --local bar | from json
assert equal (tg group get --local bar | from json).id $local_group.id "the group should be created locally"
failure (tg --url $remote.url group get --local bar | complete) "the group should not be created on the remote"

# Get each group without a location, which finds it where it is.
assert equal (tg group get foo | from json).id $group.id "the remote group should be found"
assert equal (tg group get bar | from json).id $local_group.id "the local group should be found"

# A local group shadows a remote group with the same name, and the remote group is found by its ID.
let remote_baz = tg group create baz | from json
let local_baz = tg group create --local baz | from json
assert equal (tg group get baz | from json).id $local_baz.id "the local group should shadow the remote group"
assert equal (tg group get $remote_baz.id | from json).id $remote_baz.id "the remote group should be found by its ID"
