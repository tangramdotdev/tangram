use ../../util/test.nu *
use ../../util/vfs.nu

# The store resolves dot-prefixed names in its namespace and reports missing ones as ENOENT.

vfs skip_unless_supported

let server_path = mktemp --directory
let local = server spawn --directory $server_path --config { vfs: true }
vfs assert_mounted $server_path
let root = vfs store_path $server_path

let file = tg put --no-tokens 'tg.file("member")' | referent node
tg tag put --create-ancestors .team/member $file
let group = $root | path join '.team'
assert equal (open --raw ($group | path join 'member')) 'member'
assert ('.team' in (ls --all $root | get name | path basename)) 'expected the group in the store root'
assert equal (ls $group | get name | path basename) ['member']

let missing = with-env { LC_ALL: C } { ^ls -d ($root | path join '.localized') | complete }
failure $missing
assert ($missing.stderr | str contains 'No such file or directory') $missing.stderr
