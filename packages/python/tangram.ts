import { packageTask } from "../../scripts/context.tg.ts";

export const check = packageTask(
	"python",
	"check",
	() =>
		tg.run`uv run --locked python -m ruff check . src && uv run --locked ty check src && uv run --locked python -X pycache_prefix=../../target/pycache -m compileall -q src`,
);

export const format = packageTask(
	"python",
	"format",
	() => tg.run`uv run --locked python -m ruff format .`,
);
