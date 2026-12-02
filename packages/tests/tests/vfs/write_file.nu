use ../../util/test.nu *
use ../../util/vfs.nu

# The VFS rejects file creation and writes to existing files.

vfs skip_unless_supported

let server_path = mktemp --directory
let local = server spawn --directory $server_path --config { vfs: true }
vfs assert_mounted $server_path

let id = tg put --no-tokens 'tg.directory({"file.txt":tg.file("contents")})' | str trim

let path = vfs root $server_path $id
vfs assert_read_only (^touch ($path | path join 'new.txt') | complete) 'creating a file'
vfs assert_read_only (^sh -c $'echo x > "($path | path join 'file.txt')"' | complete) 'writing to a file'
