import { expect, setSystemTime, test } from "bun:test";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import fixture from "../domain/account-api-fixture.json";
import { adminUserSchema, auditDirectory, changeBody, auditEventSchema, heldKeySchema, inviteSchema, pendingRequestSchema } from "../domain/admin";
import { AdminError, AdminLoading, AdminMissing, ConfirmScreen } from "./admin-parts";
import { EmailText } from "./email-text";
import { HistoryScreen } from "./admin-history";
import { AllKeysEmpty, AllKeysList, LimitsScreen } from "./admin-keys";
import { PeopleList, PersonChangeScreen, changeText } from "./admin-people";
import { CreateInviteForm, InvitesEmpty, InvitesList } from "./admin-invites";
import { RequestDecision, RequestsEmpty, RequestsList } from "./admin-requests";

const noop = () => {};
// Break marks inside e-mails are not part of the text a person reads.
const render = (component, props = {}) => renderToStaticMarkup(createElement(component, props)).replaceAll("<wbr/>", "");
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
  // The fixture's open invitation expires on 19 December 2026, so the clock is fixed before that day.
  setSystemTime(new Date("2026-12-15T12:00:00Z"));
  const html = render(InvitesList, { items: invites });
  setSystemTime();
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

const adminData = fixture.admin;
const users = adminData.users.items.map((item) => adminUserSchema.parse(item));
const heldKeys = adminData.keys.items.map((item) => heldKeySchema.parse(item));

test("the people list shows roles, the last-owner rule and the right action for each status", () => {
  const html = render(PeopleList, { users });
  expect(html).toContain("Titular · ativa");
  expect(html).toContain("Membro · suspensa");
  expect(html).toContain("Ana é a última titular. Outro titular precisa ser definido antes de alterar seu papel ou suspender sua conta.");
  expect(html).toContain("Membro · ativo");
  expect(html).toMatch(/<button[^>]*disabled[^>]*aria-describedby="last-owner-/);
  expect(html).toContain("/papel");
  expect(html).toContain("/suspender");
  expect(html).toContain("/reativar");
  expect(html).not.toContain("Carla");
  expect(html).toContain("Maria Eduarda de Albuquerque Vasconcelos e Oliveira");
});

test("each change to a person says what it does, and the API gets role and status together", () => {
  const [ana, bruno, maria] = users;
  expect(changeText("role", bruno).title).toBe("Alterar o papel de Bruno");
  expect(changeText("role", bruno).card).toBe("Tornar Bruno um Titular?");
  expect(changeText("role", ana).confirm).toBe("Tornar Membro");
  expect(changeText("suspend", bruno).subtitle).toBe("O acesso e todas as chaves de Bruno serão interrompidos.");
  expect(changeText("reactivate", maria).title).toBe("Reativar o acesso de Maria Eduarda de Albuquerque Vasconcelos e Oliveira?");
  expect(changeBody("role", bruno)).toEqual({ role: "owner", status: "active" });
  expect(changeBody("role", ana)).toEqual({ role: "member", status: "active" });
  expect(changeBody("suspend", bruno)).toEqual({ role: "member", status: "suspended" });
  expect(changeBody("reactivate", maria)).toEqual({ role: "member", status: "active" });
  const html = render(PersonChangeScreen, { change: "suspend", user: bruno, busy: false, failure: null, onConfirm: noop });
  expect(html).toContain("Confirmar suspensão");
  expect(html).toContain("Manter acesso");
});

test("all keys show holder, prefix, limits, validity and use, with the two actions", () => {
  const html = render(AllKeysList, { keys: heldKeys });
  expect(html).toContain("Bruno Almeida");
  expect(html).toContain("cz_live_AbCdEfGh0001");
  expect(html).toContain("60 por minuto");
  expect(html).toContain("Até 12 de dezembro de 2027");
  expect(html).toContain("Usada em 12 de dezembro de 2026, às 10h30");
  expect(html).toContain("/limites");
  expect(html).toContain("/cancelar");
  expect(html).toContain('<td class="mono">');
  expect(render(AllKeysEmpty)).toContain("Nenhuma chave ativa");
});

test("the limits form shows the current limits and the ceilings", () => {
  const html = render(LimitsScreen, { item: heldKeys[0], busy: false, failure: null, onSave: noop });
  expect(html).toContain("Alterar limites da chave Estudos");
  expect(html).toContain('value="10000"');
  expect(html).not.toContain('value="10.000"');
  expect(html).toMatch(/<span class="quantity"><input[^>]*\/><span>por minuto<\/span><\/span>/);
  expect(html).toContain("até 600 consultas por minuto, 100.000 por dia e 300 arquivos por hora");
});

test("the history lists sentences newest first, hides identity refreshes and offers more", () => {
  const events = adminData.audit.items.map((item) => auditEventSchema.parse(item));
  const directory = auditDirectory(
    users,
    adminData.invites.items.map((item) => inviteSchema.parse(item)),
    heldKeys,
  );
  const html = render(HistoryScreen, { events, directory, canLoadMore: true, loadingMore: false, onLoadMore: noop });
  expect(html).toContain("Ana aprovou o pedido de Bruno como Membro.");
  expect(html).toContain("Ana revogou o convite de daniel@example.org.");
  expect(html).toContain("Pessoa excluída criou uma chave.");
  expect(html).toContain('<summary class="btn">Ver mais</summary>');
  expect(html).toContain("12 de dezembro de 2026, às 10h15");
  expect(html).not.toContain("account.refresh");
  expect(html).toContain("Ver mais");
  expect(render(HistoryScreen, { events: [], directory, canLoadMore: false, loadingMore: false, onLoadMore: noop })).toContain("Nenhuma atividade registrada ainda.");
});

test("the shell takes its entries from shellLinks", async () => {
  const source = await Bun.file(new URL("./shell.tsx", import.meta.url)).text();
  expect(source).toContain("shellLinks(session)");
});

test("e-mails break only after @ and punctuation, with the break marks in the markup", () => {
  const html = renderToStaticMarkup(createElement(EmailText, { address: "maria.eduarda@exemplo.com.br" }));
  expect(html).toBe('<span class="email">maria.<wbr/>eduarda@<wbr/>exemplo.<wbr/>com.<wbr/>br</span>');
});

test("the administration key list keeps the limits in regular weight while the person's own list is bold", async () => {
  const css = await Bun.file(new URL("../app/saved-items.css", import.meta.url)).text();
  expect(css).toMatch(/\.account\[data-account="chaves"\] td\.mono \{\s*font-weight: 600;/);
  expect(css).not.toMatch(/\.account td\.mono \{[^}]*font-weight/);
});

test("the approval screen always bolds the name, however long, and shows the reason as written", () => {
  const short = render(RequestDecision, { item: requests[0], decision: "approve", busy: false, failure: null, onConfirm: noop });
  expect(short).toContain("<strong>Bruno Almeida</strong>");
  expect(short).toContain("Motivo: Quero acompanhar juros e inflação nos meus estudos.");
  const long = render(RequestDecision, { item: requests[1], decision: "approve", busy: false, failure: null, onConfirm: noop });
  expect(long).toContain("<strong>Maria Eduarda de Albuquerque Vasconcelos e Oliveira</strong>");
});

test("only the saved-items screens and dialogs force a 44 px button; the others keep the base height", async () => {
  const css = await Bun.file(new URL("../app/saved-items.css", import.meta.url)).text();
  expect(css).toMatch(/\.account\[data-account\^="minhas-"\] \.btn,\s*\.saved-dialog \.btn \{\s*min-height: 44px;/);
  expect(css).not.toMatch(/\.account \.btn,\s*\.saved-dialog \.btn \{[^}]*min-height/);
});
