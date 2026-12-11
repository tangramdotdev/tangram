use ../../util/test.nu *

# A push must not do work exponential in the depth of the object graph. A recursive End check that
# clones its visited set at every edge visits each node once per path that reaches it rather than
# once. The test counts the computations of a node's End state with a checkpoint.

# A chain of k directories over a distinct leaf, each naming the two directories below it. The chain
# gains one node per level and exponentially many paths.
def chain [k: int, leaf: string] {
	mut a = (tg put --no-tokens ('tg.file("' + $leaf + '")') | referent node)
	mut b = (tg put --no-tokens ('tg.directory({"z": ' + $a + '})') | referent node)
	for _ in 0..<$k {
		let c = (tg put --no-tokens ('tg.directory({"p": ' + $b + ', "q": ' + $a + '})') | referent node)
		$a = $b
		$b = $c
	}
	$b
}

# Create a remote server.
let remote = server spawn --cloud --name remote

# Create a local server.
let local = server spawn --name local --config { advanced: { checkpoints: true } }

# Add the remote.
success (tg remote put default $remote.url | complete)

# The two chains share no objects, so pushing one does not let the other short circuit on a subtree
# that the remote already stores. Each holds its levels plus the leaf and its blob.
let shallow_k = 22
let deep_k = 30
let shallow = chain $shallow_k "shallow"
let deep = chain $deep_k "deep"

# Count the computations of a node's End state in each push.
def push_end_updates [id: string] {
	let watch = checkpoint watch sync.put.remote_end.update --count
	success (tg push $id | complete)
	let count = checkpoint count $watch
	checkpoint unwatch $watch
	$count
}
let shallow_count = push_end_updates $shallow
let deep_count = push_end_updates $deep
print $'shallow: ($shallow_k + 3) objects, ($shallow_count) end updates'
print $'deep:    ($deep_k + 3) objects, ($deep_count) end updates'

# The deeper chain holds eight more objects, so its push should do about the same work, while a check that visits each node once per path does exponentially more.
assert ($shallow_count > 0)
assert ($deep_count < ($shallow_count * 2)) $'the deep push computed ($deep_count) End states, and the shallow push computed ($shallow_count)'
