// SR_SRC_DIR lets the mutation runner point the real suite at a mutated src/ copy.
import path from "node:path";
import { pathToFileURL } from "node:url";

export const srcDir = process.env.SR_SRC_DIR
  ? path.resolve(process.env.SR_SRC_DIR)
  : path.resolve(import.meta.dirname, "..", "src");

export function srcModule(file) {
  return import(pathToFileURL(path.join(srcDir, file)).href);
}

export const FAKE_CREDENTIALS = Object.freeze({ accessKeyId: "AKIDLOCALMOCK", secretAccessKey: "local-mock-secret-not-real" });
