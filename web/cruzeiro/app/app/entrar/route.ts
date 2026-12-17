import { signInDestination } from "../../../domain/account";

/**
 * The address behind "Entrar com o Google". The platform's sign-in policy must cover this path: a person without a session
 * is sent to the realm, and once signed in the request reaches this handler, which sends them on to the page they came from.
 */
export function GET(request: Request) {
  const destination = signInDestination(new URL(request.url).searchParams.get("next"));
  return new Response(null, { status: 302, headers: { Location: destination, "Cache-Control": "no-store" } });
}
