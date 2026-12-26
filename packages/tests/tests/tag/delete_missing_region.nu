use ../../util/test.nu *

skip_test --cloud

# Deleting tags fails with not found when there is nothing to delete, when another region handles the request.

let instance = instance --cloud --primary-region a --regions [{ name: a }, { name: b }] --config {
	checkout: { enabled: false },
	roles: [api indexer],
}
let region_a = server spawn --instance $instance --region a --name region-a --url (instance region url $instance a)
let region_b = server spawn --instance $instance --region b --name region-b --url (instance region url $instance b)

# The primary region handles a delete without a location, and the named region handles a delete with one.
for command in [
	[--url $region_b.url tag delete]
	[--url $region_b.url tag delete '--location=local(a)']
	[--url $region_a.url tag delete '--location=local(b)']
] {
	for arg in [[missing] [--recursive 'missing/*']] {
		let output = timeout 30s tg ...$command ...$arg | complete
		failure $output
		assert ($output.stderr | str contains "404 Not Found") $"the delete should fail with not found: ($output.stderr)"
		assert ($output.stderr | str contains "failed to find the tag")
	}
}
