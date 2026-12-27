use ../../util/test.nu *

# A sandbox can read a file through a tag without listing the store first.

if $nu.os-info.name != 'linux' {
	skip_test 'this test requires linux'
}

let local = server spawn --config { vfs: true }
let path = mktemp -d | path join greeting.txt
"hello david\n" | save $path
let target = tg checkin $path | referent node
tg tag shared $target

let sandbox = tg sandbox create --no-network | referent node
tg grant $sandbox read shared | ignore
tg index --database

let output = tg run $"--sandbox=($sandbox)" --executable /bin/sh -- -ec 'read -r greeting < /opt/tangram/store/shared; echo "$greeting"' | complete
success $output
assert equal $output.stdout "hello david\n"
