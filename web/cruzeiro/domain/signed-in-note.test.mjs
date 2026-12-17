import { expect, test } from "bun:test";
import fixture from "./account-api-fixture.json";
import { hasSignedInNote, rememberSignedIn, signedInNoteAfter } from "./signed-in-note";

const person = { kind: "person", person: fixture.me.member };
const visitor = { kind: "visitor" };
const failed = { kind: "failed", failure: { code: "connection", message: "x" } };

function memoryStorage() {
  const values = new Map();
  return { setItem: (key, value) => values.set(key, value), removeItem: (key) => values.delete(key), getItem: (key) => values.get(key) ?? null };
}
const blockedStorage = {
  setItem: () => {
    throw new Error("blocked");
  },
  removeItem: () => {
    throw new Error("blocked");
  },
  getItem: () => {
    throw new Error("blocked");
  },
};

test("a person sets the note, a visitor clears it and a failed read keeps it", () => {
  expect(signedInNoteAfter(person)).toBe("set");
  expect(signedInNoteAfter(visitor)).toBe("clear");
  expect(signedInNoteAfter(failed)).toBe("keep");
});

test("the note follows the sessions read in this browser", () => {
  const storage = memoryStorage();
  expect(hasSignedInNote(() => storage)).toBe(false);
  rememberSignedIn(() => storage, person);
  expect(hasSignedInNote(() => storage)).toBe(true);
  rememberSignedIn(() => storage, failed);
  expect(hasSignedInNote(() => storage)).toBe(true);
  rememberSignedIn(() => storage, visitor);
  expect(hasSignedInNote(() => storage)).toBe(false);
});

function storageThatThrowsWhenOpened() {
  throw new Error("SecurityError");
}

test("a browser that throws when storage is opened neither throws nor claims a note", () => {
  expect(() => rememberSignedIn(storageThatThrowsWhenOpened, person)).not.toThrow();
  expect(hasSignedInNote(storageThatThrowsWhenOpened)).toBe(false);
});

test("blocked storage neither throws nor claims a note", () => {
  expect(() => rememberSignedIn(() => blockedStorage, person)).not.toThrow();
  expect(() => rememberSignedIn(() => blockedStorage, visitor)).not.toThrow();
  expect(hasSignedInNote(() => blockedStorage)).toBe(false);
});
