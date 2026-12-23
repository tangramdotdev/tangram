use ../../util/test.nu *

let token = random chars
let local = server spawn --config {
	authentication: { root: { token: $token }, users: { providers: { insecure: true } } }
	verification: { permissions: { initial: false, final: false } }
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let team = tg --token $token group create team | from json
let project = tg --token $token group create team/project | from json
let child = tg --token $token group create team/project/child | from json
let other = tg --token $token group create other | from json
tg --token $token grant $alice.user.id admin $team.id | ignore
tg --token $token grant $bob.user.id read $team.id | ignore
tg --token $token index

# Cache the permissions on the root without looking up either child.
tg --token $alice.token grant list --resource $team.id | ignore
tg --token $bob.token group get team | ignore

# Check each relationship and preserve the permission required at the leaf.
failure (tg --token $alice.token grant list --resource $child.id | complete)
failure (tg --token $alice.token grant list --resource $child.id --ancestor $team.id | complete)
failure (tg --token $alice.token grant list --resource $child.id --ancestor $team.id --ancestor $other.id | complete)
failure (tg --token $bob.token grant list --resource $child.id --ancestor $team.id --ancestor $project.id | complete)
success (tg --token $alice.token grant list --resource $child.id --ancestor $team.id --ancestor $project.id | complete)

# An organization can anchor a path through a group to a secret or a tag.
let org = tg --token $token organization create acme | from json
let group = tg --token $token group create acme/tools | from json
let secret = 'value' | tg --token $token secret create acme/tools/key | from json
let file = tg --token $token put 'tg.file("test")' | referent node
tg --token $token tag put acme/tools/package $file | ignore
tg --token $token grant $alice.user.id admin $org.id | ignore
tg --token $token index
tg --token $alice.token grant list --resource $org.id | ignore
for resource in [$secret.id acme/tools/package] {
	failure (tg --token $alice.token grant list --resource $resource | complete)
	success (tg --token $alice.token grant list --resource $resource --ancestor $org.id --ancestor $group.id | complete)
}
