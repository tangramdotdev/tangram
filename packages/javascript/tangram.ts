import { packageTask, tools } from "../../scripts/context.tg.ts";

export const check = packageTask(
	"javascript",
	"check",
	tools.javascript,
	() => tg.run`bun run tsc && bun run oxlint ./src/main.ts`,
);

export const format = packageTask(
	"javascript",
	"format",
	tools.javascript,
	() => tg.run`bun run oxfmt --write ./src/tangram.d.ts ./src/main.ts`,
);
