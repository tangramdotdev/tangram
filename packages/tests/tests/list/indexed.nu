use ../../util/test.nu *

# List and match see writes immediately, including multiple grants that reveal the same group.
let local = server spawn --config { authentication: { users: { providers: { insecure: true } } } }
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let file = tg --token $alice.token put 'tg.file("contents")' | referent node
for version in ['01' 1 1.5 1.9 2 10] {
	tg --token $alice.token tag put -p $"tools/pkg/($version)" $file
}
for version in ['01' 1 1.5 2] {
	tg --token $alice.token grant $bob.user.id read $"tools/pkg/($version)"
}

# An exact literal selects one tag and version equality includes both spellings of one.
let args = [--token $bob.token match --local --limit 1 --all]
assert equal (tg ...$args tools/ignored | from json | length) 0
assert equal (tg ...$args tools/pkg/1.5 | from json | get specifier) [tools/pkg/1.5]
assert equal (tg ...$args 'tools/pkg/=1' | from json | get specifier) [tools/pkg/01 tools/pkg/1]
assert equal (tg ...$args --reverse 'tools/pkg/>=1,<2' | from json | get specifier) [tools/pkg/1.5 tools/pkg/1 tools/pkg/01]
assert equal (tg --token $bob.token match --local --limit 1 --reverse 'tools/pkg/^1' | from json | get specifier) [tools/pkg/1.5]

# A visible ancestor reveals only paths to readable descendants, even across page boundaries.
let list = [--token $bob.token list --local --no-users --recursive --limit 1 --all]
let expected = [tools tools/pkg tools/pkg/01 tools/pkg/1 tools/pkg/1.5 tools/pkg/2]
assert equal (tg ...$list | from json | get specifier) $expected
assert equal (tg ...$list --reverse | from json | get specifier) ($expected | reverse)
for version in ['01' 1 1.5] {
	tg --token $alice.token revoke $bob.user.id read $"tools/pkg/($version)"
}
assert equal (tg ...$list | from json | get specifier) [tools tools/pkg tools/pkg/2]
tg --token $alice.token revoke $bob.user.id read tools/pkg/2
assert equal (tg ...$list | from json | length) 0

# A grant on the group includes its private children and subsequent writes.
tg --token $alice.token grant $bob.user.id read tools
tg --token $alice.token tag put tools/pkg/1.10 $file
assert equal (tg ...$args --reverse 'tools/pkg/>1,<2' | from json | get specifier) [tools/pkg/1.10 tools/pkg/1.9 tools/pkg/1.5]
tg --token $alice.token tag delete tools/pkg/1.10
assert equal (tg ...$args --reverse 'tools/pkg/>1,<2' | from json | get specifier) [tools/pkg/1.9 tools/pkg/1.5]
