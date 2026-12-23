use ../../util/test.nu *

# A batch can contain duplicate parent entries.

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
			const a = await tg.file("batch left");
			const b = await tg.file("batch right");
			await tg.Value.store([a, b]);
			const directory = tg.Directory.withObject({ entries: { a, b } });
			const data = tg.Object.Data.withoutLocation(tg.Object.Object.toData(directory.state.object!));
			const object = { data, id: directory.id };
			await tg.client.postObjectBatch({ objects: [object, object] });
			await tg.build`true ${tg.Directory.withId(directory.id)}`;
			return true;
		}
	'
}
assert equal (tg build $path | from json) true
