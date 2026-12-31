import { rmSync } from "node:fs";

rmSync(new URL("../dist", import.meta.url), { recursive: true, force: true });
rmSync(new URL("../bin.js", import.meta.url), { force: true });
rmSync(new URL("../bin.cjs", import.meta.url), { force: true });
rmSync(new URL("../.bin.tmp.cjs", import.meta.url), { force: true });
