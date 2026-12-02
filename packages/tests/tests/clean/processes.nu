use ../../util/test.nu *

# Cleaning removes processes unreachable from any tag while retaining tagged processes and the processes they depend on.

let local = server spawn

let path = artifact {
	tangram.ts: '
		export async function a() {
			await tg.build(c);
			await tg.build(b);
			return tg.file("a");
		}
		export async function b() {
			await tg.build(e);
			await tg.build(d);
			return tg.file("b");
		}
		export function c() { return tg.file("c"); }
		export function d() { return tg.file("d"); }
		export function e() { return tg.file("e"); }
	'
}

# Build the graph once and get the IDs of the processes it ran.
let a_process = tg process spawn --no-tokens --sandbox ($path + '#a') | referent node
let outcome = tg wait $a_process | from json
assert equal $outcome.exit 0
tg index
let a_children = tg process children $a_process | from json
let c_process = $a_children.0.process | referent node
let b_process = $a_children.1.process | referent node
let b_children = tg process children $b_process | from json
let e_process = $b_children.0.process | referent node
let d_process = $b_children.1.process | referent node

# Tag b and d.
tg tag b $b_process
tg tag d $d_process

# Clean.
tg clean

# Verify a was cleaned (should fail to get).
let a_get = tg process get $a_process | complete
failure $a_get

# Verify b is still there (should succeed).
tg process get $b_process

# Verify c was cleaned (should fail to get).
let c_get = tg process get $c_process | complete
failure $c_get

# Verify d is still there (should succeed).
tg process get $d_process

# Verify e is still there (should succeed).
tg process get $e_process
