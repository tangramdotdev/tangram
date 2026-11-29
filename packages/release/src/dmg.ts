import * as fs from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import * as file from "./file.ts";
import * as process_ from "./process.ts";
import * as source from "./source.ts";

/** The version of dmgbuild that creates the disk image. */
const dmgbuild = "dmgbuild==1.6.7";

/** Create the drag-to-Applications disk image of the Tangram app, with a note between the app and the Applications link whose icon is an arrow. */
export const create = async (app: string, output: string) => {
	if (path.basename(app) !== "Tangram.app" || !(await file.isDirectory(app))) {
		throw new Error("expected the Tangram.app bundle");
	}
	const assets = path.join(source.root, "packages/macos/dmg");
	const temporary = await fs.mkdtemp(path.join(os.tmpdir(), "tangram-dmg-"));
	try {
		// Use a blank label so the note's icon reads as an arrow between the items.
		const note = path.join(temporary, "\u{2800}.rtf");
		await fs.copyFile(path.join(assets, "install.rtf"), note);
		await process_.exec([
			"swift",
			path.join(source.root, "packages/release/dmg-icon.swift"),
			path.join(assets, "arrow.png"),
			note,
		]);

		// Describe the disk image in dmgbuild's JSON settings, which follow appdmg's format.
		const settings = {
			contents: [
				{
					hide_extension: true,
					path: path.resolve(app),
					type: "file",
					x: 157,
					y: 170,
				},
				{
					hide_extension: true,
					path: note,
					type: "file",
					x: 320,
					y: 170,
				},
				{
					name: "Applications",
					path: "/Applications",
					type: "link",
					x: 483,
					y: 170,
				},
			],
			format: "UDZO",
			"icon-size": 128,
			title: "Tangram",
			window: {
				position: { x: 200, y: 160 },
				size: { height: 397, width: 640 },
			},
		};
		const settingsPath = path.join(temporary, "settings.json");
		await Bun.write(settingsPath, JSON.stringify(settings));

		// Build the disk image.
		await process_.exec([
			"uv",
			"tool",
			"run",
			"--from",
			dmgbuild,
			"dmgbuild",
			"--settings",
			settingsPath,
			"--detach-retries",
			"12",
			"Tangram",
			path.resolve(output),
		]);
	} finally {
		await file.remove(temporary);
	}
};
