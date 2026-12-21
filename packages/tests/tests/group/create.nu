use ../../util/test.nu *

# Creating a group returns its record, makes it retrievable, and grants the creator admin.

let local = server spawn --config { authentication: { users: { providers: { insecure: true } } } }

let alice = tg login --raw --name alice | from json

let group = tg --token $alice.token group create --raw project | from json
assert ($group.data.id | str starts-with "grp_") "create should return a group id"
assert ($group.data.name == "project") "the group name should match the specifier"
assert ($group.data.specifier == "project") "the group specifier should match the input"

# The creator can get the group.
let got = tg --token $alice.token group get project | from json
assert ($got.id == $group.data.id) "the created group should be retrievable"

# Preserve an explicit null when selecting a field.
assert equal (tg --token $alice.token group get project --fields parent | from json) {parent: null}

# The generic command validates the fields of the resolved group.
assert equal (tg --token $alice.token get project --fields parent | from json) {parent: null}
failure (tg --token $alice.token get project --fields status | complete)

# The creator has admin, so it can list the group's grants.
tg --token $alice.token grant list --resource project
