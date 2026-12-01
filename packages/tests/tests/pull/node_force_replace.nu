use ../../util/test.nu *

# Force replaces conflicting local nodes and their complete named subtrees during pull.

let local_source = server spawn --cloud --name local-source
let new_root = tg --url $local_source.url group create tree | from json
let new_child = tg --url $local_source.url group create tree/new | from json

let remote_destination = server spawn --name remote-destination --config {
	remotes: { default: { url: $local_source.url } }
}
let old_root = tg --url $remote_destination.url group create --local tree | from json
let old_child = tg --url $remote_destination.url group create --local tree/old | from json
let old_target = tg --url $remote_destination.url put --no-tokens 'tg.file("old")' | referent node
tg --url $remote_destination.url tag put tree/old/leaf $old_target
let old_leaf = tg --url $remote_destination.url tag get tree/old/leaf | from json
tg --url $remote_destination.url group create --local keeper
tg --url $remote_destination.url group members add --local keeper $old_root.id
tg --url $remote_destination.url organization create --local company
tg --url $remote_destination.url organization members add --local company $old_root.id
let runner = tg --url $remote_destination.url runner create --local --owner tree | from json

let output = tg --url $remote_destination.url pull --group-children tree | complete
failure $output "a pull should not replace a conflicting node without force"
assert ($output.stderr | str contains "the specifier is already in use")

tg --url $remote_destination.url pull -f --group-children tree

assert equal (
	tg --url $remote_destination.url group get --local tree | from json | get id
) $new_root.id
assert equal (
	tg --url $remote_destination.url group get --local tree/new | from json | get id
) $new_child.id
failure (
	tg --url $remote_destination.url group get --local $old_root.id | complete
) "the replaced group should be deleted"
failure (
	tg --url $remote_destination.url group get --local $old_child.id | complete
) "the replaced child should be deleted"
failure (
	tg --url $remote_destination.url tag get $old_leaf.id | complete
) "the replaced descendant tag should be deleted"
let group_members = tg --url $remote_destination.url group members list --local keeper | from json
assert not ($old_root.id in $group_members) "the replaced group should be removed from group memberships"
let organization_members = tg --url $remote_destination.url organization members list --local company | from json
assert not ($old_root.id in $organization_members) "the replaced group should be removed from organization memberships"
let runner = (
	tg --url $remote_destination.url runner list --local --all-owners --expand
	| from json
	| where data.id == $runner.data.id
	| first
)
assert (($runner.data | get --optional owner) == null) "the replaced group should be cleared as the runner owner"
