import { expect, test } from "bun:test";
import fixture from "./account-api-fixture.json";
import { shellLinks } from "./shell-links";

const labels = (session) => shellLinks(session).map(([, label]) => label);

test("a visitor, and a browser still reading the session, see Entrar", () => {
  expect(labels({ kind: "visitor" })).toContain("Entrar");
  expect(labels(null)).toContain("Entrar");
  expect(labels({ kind: "failed", failure: { code: "connection", message: "x" } })).not.toContain("Conta");
});

test("a signed-in member sees Conta to the account page instead of Entrar", () => {
  const links = shellLinks({ kind: "person", person: fixture.me.member });
  expect(links.map(([, label]) => label)).not.toContain("Entrar");
  expect(links).toContainEqual(["person", "Conta", "/app/conta"]);
  expect(links.map(([, label]) => label)).not.toContain("Administração");
});

test("an owner also sees Administração", () => {
  const links = shellLinks({ kind: "person", person: fixture.me.owner });
  expect(links.map(([, label]) => label)).toEqual(expect.arrayContaining(["Conta", "Administração"]));
});

test("Renda fixa follows stocks and remains inside the phone Menu", () => {
  const links = shellLinks(null);
  const stockPosition = links.findIndex(([, , href]) => href === "/acoes");
  expect(links[stockPosition + 1]).toEqual(["list", "Renda fixa", "/renda-fixa"]);
  expect(links.slice(0, 4).some(([, , href]) => href === "/renda-fixa")).toBe(false);
});
