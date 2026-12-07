use ../../util/test.nu *

# A server refuses to format a path for a client that is connected over TCP, because only a client on the server's unix socket can name paths.

let port = python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])' | str trim
let url = $'http://127.0.0.1:($port)'
let server = server spawn --url $url --config { http: { listeners: [{ url: $url }] } }

let path = mktemp --directory
let module = $path | path join 'tangram.ts'
'export default   "not formatted"' | save $module
let output = tg format $path | complete
failure $output 'the format should be refused'
assert ($output.stderr | str contains 'cannot name paths')
assert equal (open --raw $module) 'export default   "not formatted"'
