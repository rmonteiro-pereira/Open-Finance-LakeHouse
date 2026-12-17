import { expect, test } from "bun:test";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import fixture from "../domain/account-api-fixture.json";
import { inviteSchema, pendingRequestSchema } from "../domain/admin";
import { AdminError, AdminLoading, AdminMissing, ConfirmScreen } from "./admin-parts";
import { CreateInviteForm, InvitesEmpty, InvitesList } from "./admin-invites";
import { RequestDecision, RequestsEmpty, RequestsList } from "./admin-requests";

const noop = () => {};
const render = (component, props = {}) => renderToStaticMarkup(createElement(component, props));
const requests = fixture.admin.requests.items.map((item) => pendingRequestSchema.parse(item));
const invites = fixture.admin.invites.items.map((item) => inviteSchema.parse(item));

test("every administration screen shows the section tabs with its own tab current", () => {
  const html = render(RequestsEmpty);
  expect(html).toContain('aria-label="Administração"');
  expect(html).toMatch(/aria-current="page"[^>]*href="\/app\/admin\/pedidos"|href="\/app\/admin\/pedidos"[^>]*aria-current="page"/);
  expect(html).toContain('href="/app/admin/historico"');
});

test("the requests list shows the person, reason, time and the two decisions, with long names whole", () => {
  const html = render(RequestsList, { items: requests });
  expect(html).toContain("Quero acompanhar juros e inflação nos meus estudos.");
  expect(html).toContain("Maria Eduarda de Albuquerque Vasconcelos e Oliveira");
  expect(html).toContain("maria.eduarda.albuquerque.vasconcelos.oliveira@example.org");
  expect(html).toContain("10 de dezembro de 2026, às 10h00");
  expect(html).toContain("/app/admin/pedidos/00000000-0000-4000-8000-000000000101/aprovar");
  expect(html).toContain("/app/admin/pedidos/00000000-0000-4000-8000-000000000101/recusar");
  expect(html).not.toMatch(/ellipsis|line-clamp|text-overflow/);
});

test("no waiting requests, loading and error states", () => {
  expect(render(RequestsEmpty)).toContain("Tudo em dia");
  expect(render(AdminLoading, { tab: "pedidos", title: "Pedidos de acesso" })).toContain('role="status"');
  expect(render(AdminError, { tab: "pedidos", title: "Pedidos de acesso", onRetry: noop })).toContain("Tentar de novo");
  expect(render(AdminMissing, { tab: "pedidos", title: "Pedidos de acesso", backHref: "/app/admin/pedidos", backLabel: "Ver pedidos" })).toContain("Ver pedidos");
});

test("approving names the person, the reason and the Member role", () => {
  const html = render(RequestDecision, { item: requests[0], decision: "approve", busy: false, failure: null, onConfirm: noop });
  expect(html).toContain("Aprovar o pedido de Bruno");
  expect(html).toContain("Acesso como Membro");
  expect(html).toContain("Confirmar aprovação");
  expect(html).toContain("Voltar");
});

test("refusing says when the person may ask again and keeps the danger style", () => {
  const html = render(RequestDecision, { item: requests[1], decision: "refuse", busy: false, failure: null, onConfirm: noop });
  expect(html).toContain("Recusar o pedido de Maria?");
  expect(html).toContain("poderá pedir novamente em");
  expect(html).toContain("danger-button");
  expect(html).toContain("Manter pedido");
});

test("a failed decision shows its message", () => {
  const html = render(ConfirmScreen, {
    screen: "x",
    tab: "pedidos",
    title: "T",
    confirmLabel: "Confirmar",
    busyLabel: "Aguarde",
    keepLabel: "Voltar",
    keepHref: "/app/admin/pedidos",
    busy: false,
    failure: { code: "conflict", message: "Esta ação já foi feita." },
    onConfirm: noop,
    children: "texto",
  });
  expect(html).toContain('role="alert"');
  expect(html).toContain("Esta ação já foi feita.");
});

test("the invitations list gives each situation its chip and only open ones a Revogar button", () => {
  const html = render(InvitesList, { items: invites });
  expect(html).toContain("Usado em 12 de dezembro de 2026");
  expect(html).toContain("Expirado em 11 de dezembro de 2026");
  expect(html).toContain("Revogado em 10 de dezembro de 2026");
  expect(html).toContain("Aberto até 19 de dezembro de 2026");
  expect(html).toContain("Link aberto (sem e-mail)");
  expect(html.match(/Revogar<\/a>/g)?.length).toBe(1);
  expect(render(InvitesEmpty)).toContain("Nenhum convite ainda");
});

test("the invitation form explains the e-mail rule", () => {
  const html = render(CreateInviteForm, { busy: false, failure: null, onCreate: noop });
  expect(html).toContain("E-mail da pessoa (opcional)");
  expect(html).toContain("Sem e-mail, qualquer pessoa com o link pode aceitar uma vez.");
});

test("administration keeps secrets out of storage and logs", async () => {
  const source = await Bun.file(new URL("./admin-invites.tsx", import.meta.url)).text();
  expect(source).not.toMatch(/localStorage|sessionStorage|document\.cookie|console\./);
});
