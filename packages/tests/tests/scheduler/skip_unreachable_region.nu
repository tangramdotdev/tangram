use ../../util/test.nu *

# Leave the second region offline and make the first region decline the host.
let instance = instance --primary-region west --regions [{ name: west }, { name: east }]
let remote = server spawn --name remote
let local = server spawn --instance $instance --region west --directory (mktemp -d) --name local --url (instance region url $instance west) --config {
	roles: [api indexer scheduler],
	scheduler: { hosts: [], unplaceable_timeout: null },
}
tg --url $local.url remote put default $remote.url

# Run the build on the remote after the region fails.
let path = artifact { tangram.ts: 'export default () => "hello";' }
let output = tg --url $local.url build $path | complete
success $output "the build should skip the unreachable region"
assert equal $output.stdout "\"hello\"\n"
