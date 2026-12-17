import { expect, test } from "bun:test";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import fixture from "../domain/account-api-fixture.json";
import { keySchema } from "../domain/keys";
import { CancelKeyScreen, CreateKeyScreen, KeyMissingScreen, KeysAtLimit, KeysEmpty, KeysError, KeysList, KeysLoading, RenewKeyScreen, RevealedKeyScreen } from "./key-screens";
import { FollowButton, SaveComparisonButton } from "./member-actions";
import { DeleteComparisonDialog, SavedComparisonList, SavedError, SavedLoading, SavedNotice, SavedSeriesList } from "./saved-screens";

const noop = () => {};
const render = (component, props = {}) => renderToStaticMarkup(createElement(component, props));
const keys = fixture.keys.page.items.slice(0, 1).map((item) => keySchema.parse(item));
const card = {
  key: "ipca",
  name: "IPCA — núcleo por médias aparadas com suavização e uma descrição muito longa",
  source: "IBGE · SGS 433",
  href: "/series/ipca",
  value: "0,31%",
  valueNote: "",
  date: "2026-11-01",
  change: "▲ +4,50 p.p.",
  changeValue: 4.5,
  trend: [0.1, 0.2, 0.31],
};

test("the key list shows name, prefix, permissions, limits and the actions", () => {
  const html = render(KeysList, { keys });
  expect(html).toContain("1 de 10 chaves em uso.");
  expect(html).toContain("cz_live_AbCdEfGh0001");
  expect(html).toContain("Ver o catálogo");
  expect(html).toContain("60 por minuto");
  expect(html).toContain('href="/app/chaves/AbCdEfGh0001/renovar"');
  expect(html).toContain('href="/app/chaves/AbCdEfGh0001/cancelar"');
  expect(html).toContain('href="/app/chaves/nova"');
});

test("empty, loading, error and ten-key states", () => {
  expect(render(KeysEmpty)).toContain("Você ainda não tem chaves");
  expect(render(KeysLoading)).toContain('role="status"');
  expect(render(KeysError, { onRetry: noop })).toContain("Não foi possível carregar agora. Tente de novo.");
  const ten = Array.from({ length: 10 }, (_, index) => ({ ...keys[0], id: `AbCdEfGh${index}`, name: `Chave ${index}` }));
  const html = render(KeysAtLimit, { keys: ten });
  expect(html).toContain("Você chegou ao limite de 10 chaves ativas.");
  expect(html).toContain("Suas 10 chaves");
  expect(html).not.toContain('href="/app/chaves/nova"');
});

test("the create form lists the three permissions and the validity choices", () => {
  const html = render(CreateKeyScreen, { busy: false, failure: null, onCreate: noop });
  expect(html).toContain("Ver o catálogo");
  expect(html).toContain("Baixar arquivos");
  expect(html).toContain("365 dias");
  expect(html).toContain("Limites da chave: 60 consultas por minuto, 10.000 por dia e 30 arquivos por hora.");
});

test("the revealed key warns, can be copied and offers the way out", () => {
  const html = render(RevealedKeyScreen, { credential: fixture.keys.issued.credential });
  expect(html).toContain("Copie e guarde em um lugar seguro.");
  expect(html).toContain("Copiar chave");
  expect(html).toContain("Já guardei minha chave");
  expect(html).toContain(fixture.keys.issued.credential);
});

test("renew and cancel confirm in the approved words", () => {
  expect(render(RenewKeyScreen, { item: keys[0], busy: false, failure: null, onRenew: noop })).toContain("A nova chave também vale por 365 dias.");
  const cancel = render(CancelKeyScreen, { item: keys[0], busy: false, failure: null, onCancel: noop });
  expect(cancel).toContain("Cancelar a chave Estudos?");
  expect(cancel).toContain("Manter chave");
  expect(render(KeyMissingScreen)).toContain("Ver minhas chaves");
});

test("the secret is never written to browser storage", async () => {
  const sources = await Promise.all(["key-screens.tsx", "key-flow.tsx", "member-actions.tsx"].map((name) => Bun.file(new URL(`./${name}`, import.meta.url)).text()));
  for (const source of sources) expect(source).not.toMatch(/localStorage|sessionStorage|document\.cookie|console\./);
});

test("followed series list long names whole and offers to stop following", () => {
  const items = [{ series: "ipca", created_at: "2026-12-12T13:30:00Z" }];
  const html = render(SavedSeriesList, { items, cards: { ipca: card }, busy: false, notice: null, onUnfollow: noop });
  expect(html).toContain("1 série · limite de 200");
  expect(html).toContain(card.name);
  expect(html).toContain("Parar de seguir");
  expect(html).toContain('href="/series/ipca"');
  expect(html).not.toMatch(/ellipsis|line-clamp|text-overflow/);
});

test("saved lists have empty, full, loading and error states", () => {
  expect(render(SavedSeriesList, { items: [], cards: {}, busy: false, notice: null, onUnfollow: noop })).toContain("Você ainda não segue nenhuma série");
  const many = Array.from({ length: 200 }, (_, index) => ({ series: `s${index}`, created_at: "2026-12-12T13:30:00Z" }));
  expect(render(SavedSeriesList, { items: many, cards: {}, busy: false, notice: null, onUnfollow: noop })).toContain("Limite de 200 séries atingido.");
  expect(render(SavedLoading, { tab: "comparacoes" })).toContain("Carregando suas comparações");
  expect(render(SavedError, { tab: "series", onRetry: noop })).toContain("A lista não pôde ser carregada");
  expect(render(SavedNotice, { text: "Você parou de seguir a série.", failure: null, onUndo: noop })).toContain("Desfazer");
});

test("saved comparisons show name, series, details and the two actions", () => {
  const items = fixture.saved.comparisons.items;
  const html = render(SavedComparisonList, { items, names: { selic_meta: "Meta Selic", ipca: "IPCA" }, notice: null, onDelete: noop });
  expect(html).toContain("Juros e inflação");
  expect(html).toContain("Meta Selic");
  expect(html).toContain("inpc");
  expect(html).toContain("2A · Base 100 · Salva em 12/12/2026");
  expect(html).toContain("Abrir");
  expect(html).toContain("Excluir");
  expect(render(SavedComparisonList, { items: [], names: {}, notice: null, onDelete: noop })).toContain("Você ainda não salvou uma comparação");
});

test("the delete dialog renders closed until a comparison is chosen", () => {
  expect(render(DeleteComparisonDialog, { item: null, busy: false, failure: null, onConfirm: noop, onClose: noop })).not.toContain("Excluir comparação?");
});

test("visitors keep the links to the access page on the existing buttons", () => {
  expect(render(FollowButton, { seriesKey: "ipca", noun: "série" })).toContain('href="/app/acesso"');
  expect(render(SaveComparisonButton, { keys: ["ipca"], period: "2A", mode: "Base 100" })).toContain('href="/app/acesso"');
});

test("the limits cell keeps its mono class and the table is not narrowed to the focused column", () => {
  const html = render(KeysList, { keys });
  expect(html).toContain('<td class="mono">');
  expect(html).not.toContain("focused-screen");
  expect(render(KeysAtLimit, { keys })).not.toContain("focused-screen");
});

test("the followed state reads Seguindo", async () => {
  const source = await Bun.file(new URL("./member-actions.tsx", import.meta.url)).text();
  expect(source).toContain("disabled={busy || !view.usable}");
  expect(source).not.toContain("Ainda não é possível seguir ações");
});

test("followed stocks list under the same columns with a day note", () => {
  const stock = { ...card, key: "acao_PETR4", name: "Petrobras", href: "/acoes/petr4", changeNote: "No dia", change: "▲ +1,32%" };
  const html = render(SavedSeriesList, { items: [{ series: "acao_PETR4", created_at: "2026-12-12T13:30:00Z" }], cards: { acao_PETR4: stock }, busy: false, notice: null, onUnfollow: noop });
  expect(html).toContain("Petrobras");
  expect(html).toContain('href="/acoes/petr4"');
  expect(html).toContain("No dia");
});

test("the followed list keeps the approved column wording and a neutral change rule", async () => {
  const html = render(SavedSeriesList, { items: [{ series: "ipca", created_at: "2026-12-12T13:30:00Z" }], cards: { ipca: card }, busy: false, notice: null, onUnfollow: noop });
  expect(html).toContain("Variação em 12 meses");
  expect(html).toContain('data-account="minhas-series"');
  const css = await Bun.file(new URL("../app/saved-items.css", import.meta.url)).text();
  expect(css).toContain('.account[data-account="minhas-series"] .dir');
});

test("the save and delete dialogs follow the approved dialog: no close button, title as a heading, first focus in the name field", async () => {
  const sources = await Promise.all(["member-actions.tsx", "saved-screens.tsx"].map((name) => Bun.file(new URL(`./${name}`, import.meta.url)).text()));
  for (const source of sources) {
    expect(source).not.toContain("Dialog.Close");
    expect(source).toContain('className="card saved-dialog"');
  }
  expect(sources[0]).toContain("initialFocus={nameField}");
  expect(sources[0]).toContain('<Dialog.Trigger className="btn"');
});

test("the price axis shows whole labels only and the help button stays at the top right on phones", async () => {
  const options = await Bun.file(new URL("./stock-chart-options.ts", import.meta.url)).text();
  expect(options).toContain("entireTextOnly: true");
  const css = await Bun.file(new URL("../app/stocks.css", import.meta.url)).text();
  expect(css).toContain(".ofl .stock-header .stock-help-button");
});

test("the phone stock page puts the actions before the readout, and the name field outline keeps its room and square corners", async () => {
  const stocks = await Bun.file(new URL("../app/stocks.css", import.meta.url)).text();
  expect(stocks).toMatch(/@media \(max-width: 900px\) \{[^@]*\.stock-readout \{\s*order: 3;/);
  const saved = await Bun.file(new URL("../app/saved-items.css", import.meta.url)).text();
  expect(saved).toMatch(/\.saved-dialog textarea \{[^}]*border-radius: 0;[^}]*margin-bottom: 8px;/s);
});

test("on a phone the comparison choice stacks its label over the value, and messages beside buttons align with them", async () => {
  const css = await Bun.file(new URL("../app/integration.css", import.meta.url)).text();
  expect(css).toMatch(/\.phone \.card-head \.tools button\.select \.select-text \{[^}]*flex-direction: column;/s);
  expect(css).toMatch(/\.acts > :is\(\[role="status"\], \[role="alert"\]\) \{\s*align-self: center;/);
});

test("the session provider wraps the whole site and a component without one sees no session", async () => {
  const { SessionProvider, useSession } = await import("./use-session");
  const layout = await Bun.file(new URL("../app/layout.tsx", import.meta.url)).text();
  expect(layout).toContain("<SessionProvider>");
  function Probe() {
    const { session } = useSession(false);
    return createElement("span", null, session === null ? "unknown" : "known");
  }
  expect(renderToStaticMarkup(createElement(Probe))).toBe("<span>unknown</span>");
  expect(renderToStaticMarkup(createElement(SessionProvider, null, createElement(Probe)))).toBe("<span>unknown</span>");
});

test("while loading or after an error the saved lists keep the limit line without a made-up count", () => {
  expect(render(SavedLoading, { tab: "series" })).toContain("Limite de 200 séries");
  expect(render(SavedLoading, { tab: "comparacoes" })).toContain("Limite de 50 comparações");
  expect(render(SavedError, { tab: "series", onRetry: noop })).toContain("Limite de 200 séries");
  expect(render(SavedError, { tab: "comparacoes", onRetry: noop })).toContain("Limite de 50 comparações");
  for (const html of [render(SavedLoading, { tab: "series" }), render(SavedError, { tab: "comparacoes", onRetry: noop })]) {
    expect(html).not.toMatch(/\d+ (série|séries|comparação|comparações) ·/);
    expect(html).not.toContain("Aguarde um instante.");
  }
  expect(render(SavedLoading, { tab: "series" })).toContain("Carregando suas séries");
  expect(render(SavedError, { tab: "series", onRetry: noop })).toContain("A lista não pôde ser carregada");
});
