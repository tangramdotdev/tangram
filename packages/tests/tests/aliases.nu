use ../util/test.nu *

# The aliases accept the same arguments as their canonical commands.
assert equal (tg runner add --help) (tg runner create --help)
assert equal (tg token add --help) (tg token create --help)

# Both removal aliases destroy a sandbox created with add.
let local = server spawn
for alias in [rm remove] {
	let sandbox = tg sbx add --no-network | referent node
	tg sbx $alias $sandbox
	tg wait $sandbox | ignore
}
