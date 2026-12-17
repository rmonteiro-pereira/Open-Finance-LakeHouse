import Link from "next/link";
import { ACCOUNT_PATH, COMPARISONS_PATH, KEYS_PATH, SERIES_PATH } from "../domain/account-routes";

export type AccountTab = "conta" | "series" | "comparacoes" | "chaves";

const allTabs: { tab: AccountTab; label: string; href: string }[] = [
  { tab: "conta", label: "Minha conta", href: ACCOUNT_PATH },
  { tab: "series", label: "Minhas séries", href: SERIES_PATH },
  { tab: "comparacoes", label: "Minhas comparações", href: COMPARISONS_PATH },
  { tab: "chaves", label: "Minhas chaves", href: KEYS_PATH },
];

/** The row above an account screen. The main screens list the saved items too; the steps inside a flow keep the short row. */
export function AccountTabs({ current, saved = false }: { current: AccountTab; saved?: boolean }) {
  const tabs = saved ? allTabs : allTabs.filter(({ tab }) => tab === "conta" || tab === "chaves");
  return (
    <nav className={saved ? "tabs account-tabs saved-tabs" : "tabs account-tabs"} aria-label="Conta e conexão">
      {tabs.map(({ tab, label, href }) => (
        <Link key={tab} href={href} aria-current={tab === current ? "page" : undefined} data-on={tab === current ? "" : undefined}>
          {label}
        </Link>
      ))}
    </nav>
  );
}
