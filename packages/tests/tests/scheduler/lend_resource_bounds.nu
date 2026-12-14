use ../../util/test.nu *

# A child can borrow the only sandbox slot even when its parent has no memory or storage to lend.
if $nu.os-info.name != 'linux' { skip_test 'this test requires Linux sandboxes' }

let local = server spawn --config {
	runner: {
		memory: 536870912,
		sandbox_pool_size: 0,
		sandboxes: 1,
		storage: 268435456,
	},
}

let path = artifact {
	tangram.ts: '
		const mib = 1024 ** 2;
		export const fixed = () => tg.build(parent, "fixed").sandbox({
			memory: { min: 256 * mib, max: 256 * mib },
			storage: { min: 64 * mib, max: 64 * mib },
		});
		export const unbounded = () => tg.build(parent, "unbounded").sandbox({
			memory: { min: 256 * mib },
			storage: { min: 64 * mib },
		});
		export const parent = async (name: string) => {
			let bounds = name === "fixed" ? {} : { memory: 1024 * mib, storage: 512 * mib };
			let process = await tg.spawn(child, name).sandbox(bounds);
			let outcome = await process.wait();
			tg.assert(outcome.output === name);
			return await process.sandbox;
		};
		export const child = (name: string) => name;
	',
}

# Fixed bounds leave no excess to inherit, so the child keeps its omitted limits.
let output = timeout 30s tg build $'($path)#fixed' | complete
success $output 'the child should run using the slot lent by its parent'
let sandbox = $output.stdout | from json
let data = tg sandbox get $sandbox | from json | get data
assert equal $data.allocation.memory {}
assert equal $data.allocation.storage {}

# An unbounded parent has paid only for its minima and keeps them while waiting.
let output = timeout 30s tg build $'($path)#unbounded' | complete
success $output 'the runner should supply the bounded child from its remaining budget'
let sandbox = $output.stdout | from json
let data = tg sandbox get $sandbox | from json | get data
assert equal $data.allocation.memory.max 268435456
assert equal $data.allocation.storage.max 201326592
