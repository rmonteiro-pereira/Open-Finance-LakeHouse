import { expect, test } from "bun:test";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import fixture from "../domain/account-api-fixture.json";
import {
  AccountScreen,
  DeleteScreen,
  ErrorScreen,
  InviteScreen,
  LastOwnerScreen,
  LoadingScreen,
  PendingEntryScreen,
  PendingScreen,
  RefusedScreen,
  RequestScreen,
  SuspendedScreen,
  VisitorScreen,
} from "./account-screens";

const noop = () => {};
// Break marks inside e-mails are not part of the text a person reads.
const render = (component, props = {}) => renderToStaticMarkup(createElement(component, props)).replaceAll("<wbr/>", "");
const member = fixture.me.member;
const owner = fixture.me.owner;

test("a visitor is offered Google sign-in that returns to the access page", () => {
  const html = render(VisitorScreen, { signInHref: "/oauth2/start?rd=%2Fapp%2Facesso", onBack: noop });
  expect(html).toContain("Entre para usar os dados");
  expect(html).toContain('href="/oauth2/start?rd=%2Fapp%2Facesso"');
  expect(html).toContain("Entrar com o Google");
});

test("the request form shows who is asking and what the owner will see", () => {
  const html = render(RequestScreen, { person: fixture.me.first_sign_in, reason: "", busy: false, failure: null, onReason: noop, onSubmit: noop });
  expect(html).toContain("Pessoa Exemplo");
  expect(html).toContain("pessoa@example.org");
  expect(html).toContain("O titular verá seu nome, e-mail, motivo e a data do pedido.");
  expect(html).not.toContain("disabled");
  expect(html).not.toContain('role="alert"');
});

test("the error screen keeps the approved body text and the tab row", () => {
  const html = render(ErrorScreen, { onRetry: noop });
  expect(html).toContain("Não foi possível carregar agora. Tente de novo.");
  expect(html).toContain("Minhas chaves");
  expect(render(LoadingScreen)).toContain("Minhas chaves");
  expect(render(DeleteScreen, { busy: false, failure: null, onConfirm: noop })).toContain("Minhas chaves");
});

test("a failed request shows its message as an alert", () => {
  const failure = { code: "conflict", message: "Já existe um pedido em análise." };
  const html = render(RequestScreen, { person: fixture.me.first_sign_in, reason: "Estudo", busy: false, failure, onReason: noop, onSubmit: noop });
  expect(html).toContain('role="alert"');
  expect(html).toContain("Já existe um pedido em análise.");
});

test("pending, suspended and loading states say what is happening", () => {
  expect(render(PendingScreen)).toContain("Pendente");
  expect(render(SuspendedScreen)).toContain("Acesso suspenso");
  expect(render(LoadingScreen)).toContain('role="status"');
});

test("a refused request shows the date and blocks the button until then", () => {
  const waiting = render(RefusedScreen, { retryAt: "2027-01-11T15:00:00Z", canAskAgain: false, onAskAgain: noop });
  expect(waiting).toContain("A partir de 11 de janeiro de 2027.");
  expect(waiting).toMatch(/<button[^>]*disabled[^>]*aria-describedby="retry-date"/);
  const open = render(RefusedScreen, { retryAt: "2027-01-11T15:00:00Z", canAskAgain: true, onAskAgain: noop });
  expect(open).not.toMatch(/<button[^>]*disabled/);
});

test("the error screen names the problem and offers another try", () => {
  const html = render(ErrorScreen, { onRetry: noop });
  expect(html).toContain("Tentar de novo");
  expect(html).toContain("Não foi possível carregar agora. Tente de novo.");
});

test("an invitation waits for sign-in, accepts, fails and reports an incomplete link", () => {
  expect(render(InviteScreen, { signInHref: "/oauth2/start?rd=x", progress: "waiting", failure: null })).toContain("Entrar com o Google e aceitar");
  expect(render(InviteScreen, { signInHref: null, progress: "accepting", failure: null })).toContain("Aceitando o convite.");
  expect(render(InviteScreen, { signInHref: null, progress: "failed", failure: { code: "not_found", message: "Este convite não está mais disponível." } })).toContain(
    "Este convite não está mais disponível.",
  );
  expect(render(InviteScreen, { signInHref: null, progress: "incomplete", failure: null })).toContain("incompleto");
});

test("Minha conta shows the data, the link to keys and the way to delete", () => {
  const html = render(AccountScreen, { person: member, signOutHref: null });
  expect(html).toContain("Pessoa Exemplo");
  expect(html).toContain("Membro");
  expect(html).toContain('href="/app/chaves"');
  expect(html).toContain('href="/app/conta/excluir"');
  expect(html).not.toContain(">Sair<");
});

test("Sair appears only when the platform's sign-out address is configured", () => {
  expect(render(AccountScreen, { person: owner, signOutHref: "/oauth2/sign_out" })).toContain('href="/oauth2/sign_out"');
});

test("the delete screen says what goes and what stays, and surfaces a failure", () => {
  const html = render(DeleteScreen, { busy: false, failure: { code: "not_admitted", message: "Esta conta não pode fazer isso agora." }, onConfirm: noop });
  expect(html).toContain("Apagados:");
  expect(html).toContain("Pessoa excluída");
  expect(html).toContain("Esta conta não pode fazer isso agora.");
  expect(html).toContain("Manter minha conta");
});

test("the last owner sees why deletion is off and where to name another Titular", () => {
  const html = render(LastOwnerScreen, { person: owner });
  expect(html).toMatch(/<button[^>]*disabled[^>]*aria-describedby="last-owner-reason"/);
  expect(html).toContain("Você é a última titular. Defina outra pessoa como Titular antes de excluir sua conta.");
  expect(html).toContain("Pessoa Exemplo · última titular".replace("Pessoa Exemplo", owner.name));
  expect(html).toContain('href="/app/admin/pessoas"');
});

test("screens never clip text", () => {
  const html = [render(LoadingScreen), render(AccountScreen, { person: member, signOutHref: null })].join("");
  expect(html).not.toMatch(/ellipsis|line-clamp|text-overflow/);
});

test("the download entry says Voltar ao gráfico, as the telas do", () => {
  expect(render(VisitorScreen, { signInHref: "/oauth2/start?rd=x", onBack: noop })).toContain("Voltar ao gráfico");
});

test("a waiting person coming from a button sees the analysis card with both buttons", () => {
  const html = render(PendingEntryScreen, { onBack: noop });
  expect(html).toContain("Seu pedido está em análise");
  expect(html).toContain("Aguarde a resposta do titular");
  expect(html).toContain("Você pode continuar consultando os gráficos abertos.");
  expect(html).toContain('href="/app/acesso/pedido"');
  expect(html).toContain("Ver meu pedido");
  expect(html).toContain("Voltar ao gráfico");
});

test("the sent request screen has no extra line about open charts", () => {
  const html = render(PendingScreen);
  expect(html).toContain("Seu pedido foi enviado.");
  expect(html).not.toContain("gráficos abertos");
});

test("the sent request screen says the day the request was made", () => {
  const html = render(PendingScreen, { requestedAt: fixture.me.request_sent.access_request.requested_at });
  expect(html).toContain("Seu pedido foi enviado em 12 de dezembro de 2026.");
});

test("the invitation falls back to general words when there is no preview", () => {
  const html = render(InviteScreen, { signInHref: "/oauth2/start?rd=x", progress: "waiting", failure: null });
  expect(html).toContain("Um titular convidou você para participar como Membro.");
  expect(html).toContain("Convite de uso único, válido por 7 dias.");
  expect(html).not.toMatch(/até \d/);
});

test("the invitation names the inviter and the last day from the preview before sign-in", () => {
  const html = render(InviteScreen, { signInHref: "/oauth2/start?rd=x", progress: "waiting", failure: null, preview: fixture.invite_preview });
  expect(html).toContain("Titular Exemplo convidou você para participar como Membro.");
  expect(html).toContain("Convite de uso único, válido por 7 dias, até 24 de dezembro de 2026.");
});

test("sign-out sits in the account heading, not in an extra card", () => {
  const html = render(AccountScreen, { person: member, signOutHref: "/oauth2/sign_out" });
  expect(html).toContain('<a class="btn" href="/oauth2/sign_out">Sair</a>');
  expect(html).not.toContain("<h6>Sair</h6>");
});

test("the empty reason is caught by the browser's own required check, with no extra line on the screen", () => {
  const html = render(RequestScreen, { person: fixture.me.first_sign_in, reason: "", busy: false, failure: null, onReason: noop, onSubmit: noop });
  expect(html).toMatch(/<textarea[^>]*required/);
  expect(html).not.toContain("antes de enviar o pedido");
  expect(html).not.toContain("noValidate");
});
