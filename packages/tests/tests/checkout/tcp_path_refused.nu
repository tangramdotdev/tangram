use ../../util/test.nu *

# A server refuses a checkout to a path from a client that is connected over TCP, which cannot name paths.

let port = ^python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])' | str trim
let url = $'http://127.0.0.1:($port)'
let server = server spawn --url $url --config { http: { listeners: [{ url: $url }] } }
let id = tg put 'tg.file("hello")' | referent node

let path = mktemp --directory | path join 'file'
let output = tg checkout $id --path $path | complete
failure $output 'the checkout should be refused'
assert ($output.stderr | str contains 'cannot name paths')
assert (not ($path | path exists)) 'the server should not create the file'
