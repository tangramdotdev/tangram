use ../../util/test.nu *

# Every listing uses the same page, collection, and CLI output contract.
def check_pages [args: list<string>] {
	let expected = tg ...$args --limit 1000 --verbose | from json
	assert (($expected.items | length) > 1) "the fixture should span multiple pages"
	let first_output = tg --no-quiet ...$args --limit 1 --verbose | complete
	success $first_output
	assert equal $first_output.stderr ""
	let first = $first_output.stdout | from json
	assert equal $first.items ($expected.items | first 1)
	mut page = $first
	mut items = $page.items
	while ($page | get --optional cursor) != null {
		$page = ^tg ...$args --limit 1 --cursor $page.cursor --verbose | from json
		$items = $items | append $page.items
		assert (($items | length) <= ($expected.items | length)) "pagination should terminate"
	}
	assert equal $items $expected.items
	let all = tg --no-quiet ...$args --all --limit 1 --verbose | complete
	success $all
	assert equal $all.stderr ""
	assert equal ($all.stdout | from json) $expected
	let rows = tg ...$args --limit 1000 | from json
	assert equal ($rows | length) ($expected.items | length)
	let remaining = tg ...$args --all --limit 1 --cursor $first.cursor | from json
	assert equal $remaining ($rows | skip 1)
	let flat = tg --no-quiet ...$args --limit 1 | complete
	success $flat
	assert equal ($flat.stdout | from json) ($rows | first 1)
	assert ($flat.stderr | str contains $first.cursor) "the info message should include the cursor"
	let all = tg --no-quiet ...$args --all --limit 1 | complete
	success $all
	assert equal $all.stderr ""
	assert equal ($all.stdout | from json) $rows
	for limit in ["0" "1001"] {
		failure (tg ...$args --limit $limit | complete)
	}
	for cursor in ["!" "bm90IGpzb24" "eyJ2ZXJzaW9uIjoiVjEifQ"] {
		failure (tg ...$args --cursor $cursor | complete)
	}
}

let local = server spawn --config {
	authentication: { root: { token: "root-token" }, users: { providers: { insecure: true } } },
	remotes: { configured: { url: "http://localhost:9999" } },
}
let alice = tg login --verbose --name alice | from json
let bob = tg login --verbose --name bob | from json
let carol = tg login --verbose --name carol | from json

let runners = 1..3 | each { tg --token $alice.token runner create --owner $alice.user.id | from json }
tg --token "root-token" runner create
check_pages [--token $alice.token runner list]
check_pages [--token "root-token" runner list --any-owner]
let first = tg --token "root-token" runner list --any-owner --limit 1 --verbose | from json
let scoped = tg --token $alice.token runner list --cursor $first.cursor --all --all-columns | from json
assert ($scoped | all { $in.owner == $alice.user.id }) "a cursor should preserve owner scoping"

let runner = $runners.0.data.id
1..3 | each { tg --token $alice.token token create --principal $runner } | ignore
check_pages [--token $alice.token token list --principal $runner]

for kind in [group organization] {
	tg --token $alice.token $kind create $kind
	for member in [$bob.user.id $carol.user.id] {
		tg --token $alice.token $kind members add $kind $member
	}
	check_pages [--token $alice.token $kind members list $kind]
}

# Composite grant positions must include the creator to preserve tied subjects and resources.
tg --token $alice.token grant $carol.user.id admin group
tg --token $alice.token grant $bob.user.id read group
tg --token $carol.token grant $bob.user.id write group
check_pages [--token $alice.token grant list --resource group]
check_pages [--token $bob.token grant list --subject $bob.user.id]

for name in [zeta alpha beta] {
	tg --token "root-token" remote put $name http://localhost:9999
}
check_pages [--token "root-token" remote list]
let remotes = tg --token "root-token" remote list --all --all-columns | from json
assert equal $remotes.name [configured zeta alpha beta] "remotes should be listed in the order they were created"

let paths = 1..3 | each {
	let path = artifact { tangram.ts: 'export default () => 42;' }
	tg --token $alice.token checkin $path --watch | ignore
	$path
}
check_pages [--token $alice.token watch list]
let watches = tg --token $alice.token watch list --all | from json
assert equal $watches.path ($paths | sort)
let first = tg --token $alice.token watch list --limit 1 --verbose | from json
tg --token $alice.token watch delete $first.items.0.path
let remaining = tg --token $alice.token watch list --cursor $first.cursor --all --limit 1 | from json
assert equal $remaining.path ($paths | sort | skip 1)
let other = tg --token $bob.token watch list --cursor $first.cursor --all | from json
assert equal $other []
