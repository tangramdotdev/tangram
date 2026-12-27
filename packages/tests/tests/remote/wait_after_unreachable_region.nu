use ../../util/test.nu *

# A wait reaches a remote after the connection to an earlier region fails.
let instance = instance --primary-region west --regions [{ name: west }, { name: east }]
let remote = server spawn --name remote
let local = server spawn --instance $instance --region west --directory (mktemp -d) --name local --url (instance region url $instance west)
tg --url $local.url remote put default $remote.url

# Leave east offline and wait for a process that only the remote has.
let path = artifact { tangram.ts: 'export default () => "done";' }
let process = tg --url $remote.url build --detach $path | referent node
success (tg --url $remote.url wait $process | complete)
tg --url $remote.url index
let output = timeout 30s tg --url $local.url wait $process | complete
success $output "the wait should reach the remote"
assert equal ($output.stdout | from json | get output) done
