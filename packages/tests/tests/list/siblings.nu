use ../../util/test.nu *

# A recursive page can cross groups with inherited reads and groups visible only through a tag.
let local = server spawn --cloud --config { authentication: { users: { providers: { insecure: true } } } }
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let file = tg --token $alice.token put 'tg.file("contents")' | referent node
mut expected = []
for i in 1..35 {
	let group = $"g($i)"
	tg --token $alice.token tag put -p $"($group)/a" $file
	tg --token $alice.token tag put $"($group)/b" $file
	$expected = $expected | append $group | append $"($group)/a"
	if $i mod 2 == 0 {
		tg --token $alice.token grant public read $group
		$expected = $expected | append $"($group)/b"
	} else {
		tg --token $alice.token grant $bob.user.id read $"($group)/a"
	}
}

# Force a continuation inside the first group while its siblings are pending.
for i in 1..12 {
	tg --token $alice.token tag put --public $"g1/v($i)" $file
}
let versions = 1..12 | each { |i| $"g1/v($i)" }
let expected = ($expected | first 2) | append $versions | append ($expected | skip 2)
let args = [--token $bob.token list --local --recursive --no-users --all]
for limit in [7 100] {
	assert equal (tg ...$args --limit $limit | from json | get specifier) $expected
	assert equal (tg ...$args --limit $limit --reverse | from json | get specifier) ($expected | reverse)
}
