import type { Session } from "./account-client";

/** The key of the non-secret note that this browser had a signed-in person. */
export const SIGNED_IN_NOTE = "cruzeiro:signed-in";

export type NoteChange = "set" | "clear" | "keep";

/** A person sets the note, a visitor clears it, and an unreadable answer leaves it as it was. */
export function signedInNoteAfter(session: Session): NoteChange {
  if (session.kind === "person") return "set";
  if (session.kind === "visitor") return "clear";
  return "keep";
}

/** Storage is opened by a function because merely touching `localStorage` throws when the browser blocks it. */
type StorageOpener<Method extends keyof Storage> = () => Pick<Storage, Method>;

/** Apply the change to a storage. Storage may be blocked; the note only saves a request, so losing it is harmless. */
export function rememberSignedIn(openStorage: StorageOpener<"setItem" | "removeItem">, session: Session): void {
  const change = signedInNoteAfter(session);
  try {
    const storage = openStorage();
    if (change === "set") storage.setItem(SIGNED_IN_NOTE, "1");
    if (change === "clear") storage.removeItem(SIGNED_IN_NOTE);
  } catch {
    // Blocked storage: nothing to remember.
  }
}

/** Whether the note says this browser had a signed-in person. Blocked storage reads as no note. */
export function hasSignedInNote(openStorage: StorageOpener<"getItem">): boolean {
  try {
    return openStorage().getItem(SIGNED_IN_NOTE) === "1";
  } catch {
    return false;
  }
}
