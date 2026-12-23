// B3's rows may be shown on the site and not redistributed, so the scripts that compare with an approved page never write them inside a git repository.
import fs from "node:fs";
import path from "node:path";

/** Whether a file would be in a git repository. A worktree has a file named .git instead of a folder. */
function isInRepository(file) {
  // The file or its folder may be a link into a repository, so the real place is what counts.
  let folder = fs.existsSync(file) ? path.dirname(fs.realpathSync(file)) : fs.realpathSync(path.dirname(path.resolve(file)));
  while (!fs.existsSync(path.join(folder, ".git"))) {
    if (folder === path.dirname(folder)) return false;
    folder = path.dirname(folder);
  }
  return true;
}

/** Stop before anything is read when the rows of B3 would be written inside a repository. */
export function refuseRepository(file) {
  if (isInRepository(file)) throw new Error("The rows of B3 must not be written inside a git repository.");
}
