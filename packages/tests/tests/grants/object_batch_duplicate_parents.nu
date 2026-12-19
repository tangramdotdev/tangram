use ../../util/test.nu *

# A batch can contain duplicate parent entries in either order.

let local = server spawn --name local --config {
	verification: {
		permissions: {
			final: false
			initial: false
		}
	}
}
let path = artifact {
	tangram.ts: '
		export default async function () {
			for (const reverse of [false, true]) {
				const a = await tg.file(`batch left ${reverse}`);
				const b = await tg.file(`batch right ${reverse}`);
				await tg.Value.store([a, b]);
				const directory = tg.Directory.withObject({ entries: { a, b } });
				const data = tg.Object.Data.withoutLocation(tg.Object.Object.toData(directory.state.object!));
				const id = directory.id;
				const left = { children: [tg.Object.toReferent(a), { node: b.id }], data, id };
				const right = { children: [{ node: a.id }, tg.Object.toReferent(b)], data, id };
				const output = await tg.client.postObjectBatch({ objects: reverse ? [right, left] : [left, right] });
				tg.assert(output.objects.length === 2);
				for (const object of output.objects) {
					tg.assert(object.node === id);
				}
				await tg.build`true ${directory}`;
			}
			return true;
		}
	'
}
assert equal (tg build $path | from json) true
