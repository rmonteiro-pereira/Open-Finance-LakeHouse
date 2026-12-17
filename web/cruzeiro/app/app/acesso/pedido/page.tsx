import { AccessFlow } from "../../../../components/account-flow";

/** "Ver meu pedido": the request a person has sent, while it waits for an answer. */
export default function RequestPage() {
  return <AccessFlow view="pedido" />;
}
