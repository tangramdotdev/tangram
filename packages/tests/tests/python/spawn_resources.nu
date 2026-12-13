use ../../util/test.nu *

# Python process overrides and sandbox settings use the same resource bounds.
if $nu.os-info.name != 'linux' { skip_test 'this test requires Linux resource limits' }

let local = server spawn
let path = artifact {
	'main.tg.py': '
		async def child():
			return "ok"

		async def default():
			sandboxes = []
			for builder in [
				tg.spawn(child).sandbox().cpu(1),
				tg.spawn(child).sandbox({"cpu": 1, "memory": 268435456, "storage": 67108864}).cpu(0.5),
				tg.spawn(child).sandbox().cpu({"min": 0.25, "max": 1}),
			]:
				process = await builder
				await process.wait()
				sandboxes.append(await process.sandbox)
			return sandboxes
	',
}

let data = tg run ($path | path join main.tg.py) | from json | each {|id| tg sandbox get $id | from json | get data }
assert equal $data.0.cpu { max: 1 }
assert equal $data.1.cpu { max: 0.5 }
assert equal $data.1.memory { max: 268435456 }
assert equal $data.1.storage { max: 67108864 }
assert equal $data.2.cpu { min: 0.25, max: 1 }
