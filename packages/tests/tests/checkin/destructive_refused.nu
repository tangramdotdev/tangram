use ../../util/test.nu *

# A client's destructive checkin is refused and leaves the files in place.

let server = server spawn
let path = artifact { file: 'hello' }
let output = tg checkin --no-tokens --destructive --no-ignore $path | complete
failure $output 'a destructive checkin by a client should be refused'
assert ($output.stderr | str contains 'only the server may check in destructively')
assert equal (open --raw ($path | path join file)) 'hello'
