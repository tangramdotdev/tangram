use ../../util/test.nu *
use ../../util/vfs.nu

# The VFS reads an object from a remote when it is absent locally.

vfs skip_unless_supported

let server_path = mktemp --directory
let remote = server spawn --name remote
let local = server spawn --directory $server_path --name local --config {
	vfs: true
	remotes: { entries: { default: { url: $remote.url } } }
}
vfs assert_mounted $server_path

let id = tg checkin (artifact { file.txt: 'contents' }) | referent node
tg push $id
tg clean
let root = vfs root $server_path $id

assert ((ls $root | get name | path basename) == ['file.txt']) 'unexpected directory entries'
assert ((open --raw ($root | path join 'file.txt')) == 'contents') 'unexpected file contents'
