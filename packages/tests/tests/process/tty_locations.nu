use ../../util/test.nu *

# TTY size writes discover an existing process across multiple candidate locations.
let remote = server spawn --name remote
let local_client = server spawn --name local-client --config { remotes: { entries: { default: { url: $remote.url } } } }
let path = artifact { tangram.ts: 'export default () => "done";' }
let process = tg --url $remote.url spawn --tty=24,80 $path | referent node
tg --url $remote.url wait $process | ignore
tg --url $remote.url index
let socket = $local_client.url | str replace 'http+unix://' '' | url decode | path expand
http put --max-time 10sec --unix-socket $socket --content-type application/json $'http://localhost/processes/($process)/tty/size' { location: 'local,remote', size: { rows: 40, cols: 100 } } | ignore
