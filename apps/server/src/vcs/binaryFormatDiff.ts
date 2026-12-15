import { CHECKPOINT_DIFF_TRUNCATED_MARKER } from "@t3tools/contracts";
import { filePreviewKind, type FilePreviewKind } from "@t3tools/shared/filePreview";

const BINARY_FILE_KINDS: ReadonlySet<FilePreviewKind> = new Set([
  "pdf",
  "image",
  "video",
  "audio",
  "font",
  "archive",
  "sqlite",
  "docx",
  "xlsx",
  "pptx",
  "odt",
  "ods",
  "odp",
  "epub",
]);

// Git counts a file as binary only when its first 8 KB hold a NUL byte, so a PDF or image with a
// text-looking header would get a line count. SVG is the one text image format.
export function isBinaryFormat(path: string): boolean {
  return BINARY_FILE_KINDS.has(filePreviewKind({ name: path })) && !/\.svg$/i.test(path);
}

const patchPathToken = (line: string) => (line.endsWith("\t") ? line.slice(0, -1) : line);

function hasBinaryFormatPatch(patch: string): boolean {
  let at = patch.startsWith("diff --git ") ? 0 : patch.indexOf("\ndiff --git ");
  if (at >= 0 && patch.startsWith("\n", at)) at += 1;
  while (at >= 0) {
    for (let i = patch.indexOf("\n", at); i >= 0;) {
      const end = patch.indexOf("\n", ++i);
      if (patch.startsWith("@@", i) || patch.startsWith("diff --git ", i)) break;
      if (patch.startsWith("--- ", i) && end >= 0 && patch.startsWith("+++ ", end + 1)) {
        const plusEnd = patch.indexOf("\n", end + 5);
        const oldPath = patchPathToken(patch.slice(i + 4, end));
        const newPath = patchPathToken(patch.slice(end + 5, plusEnd < 0 ? patch.length : plusEnd));
        const path = newPath === "/dev/null" ? oldPath : newPath;
        if (isBinaryFormat(path.replace(/^"|"$/g, ""))) return true;
      }
      if (end < 0) return false;
      i = end;
    }
    const next = patch.indexOf("\ndiff --git ", at + 11);
    at = next < 0 ? -1 : next + 1;
  }
  return false;
}

// Clients count a patch's lines, so a binary format's text hunks become the line Git prints for
// a file it detects as binary.
export function collapseBinaryFormatPatches(output: string): string {
  // A process cut off at its output limit ends with a marker, which must stay last.
  const truncated = output.endsWith(CHECKPOINT_DIFF_TRUNCATED_MARKER);
  const patch = truncated ? output.slice(0, -CHECKPOINT_DIFF_TRUNCATED_MARKER.length) : output;
  if (!hasBinaryFormatPatch(patch)) return output;
  const lines = patch.split("\n");
  const kept: string[] = [];
  let inHeader = false;
  let skipping = false;
  for (let index = 0; index < lines.length; index += 1) {
    const line = lines[index]!;
    if (line.startsWith("diff --git ")) {
      inHeader = true;
      skipping = false;
    } else if (skipping) {
      continue;
    } else if (line.startsWith("@@")) {
      inHeader = false;
    } else if (inHeader && line.startsWith("--- ") && lines[index + 1]?.startsWith("+++ ")) {
      const oldPath = patchPathToken(line.slice(4));
      const newPath = patchPathToken(lines[index + 1]!.slice(4));
      const path = newPath === "/dev/null" ? oldPath : newPath;
      if (isBinaryFormat(path.replace(/^"|"$/g, ""))) {
        kept.push(`Binary files ${oldPath} and ${newPath} differ`);
        skipping = true;
        continue;
      }
    }
    kept.push(line);
  }
  // A skipped last section also skipped the patch's final newline.
  return (
    kept.join("\n") +
    (skipping && patch.endsWith("\n") ? "\n" : "") +
    (truncated ? CHECKPOINT_DIFF_TRUNCATED_MARKER : "")
  );
}
