# Comparação visual local

O snapshot de teste serve exclusivamente para comparar a lista e as páginas de séries com os mesmos valores da referência. Nunca publique esse diretório nem configure uma instância de produção para usá-lo.

`mock_snapshot.py` lê `series.json` e `observations.csv` do diretório de dados da referência e escreve uma publicação local com `latest.json`, catálogo, observações em Parquet e o mart de juro real. Requer Python e Polars.

```sh
python mock_snapshot.py DIRETORIO_DOS_DADOS .snapshot
python -m http.server 8766 --bind 127.0.0.1 --directory .snapshot
```

Inicie a aplicação com `SNAPSHOT_URL=http://127.0.0.1:8766`. O leitor de produção continua sendo o mesmo leitor de publicações; os arquivos de teste não entram no código da aplicação.

`capture-matrix.mjs` requer Playwright e Chromium. `PLAYWRIGHT_MODULE` permite indicar o pacote instalado; `CHROMIUM_BINARY` indica o executável. A origem da aplicação deve usar `localhost` para permitir a conexão de desenvolvimento do Next.js. O script bloqueia requisições externas e remove somente o indicador de desenvolvimento do Next.js das capturas.

```sh
bun capture-matrix.mjs REFERENCIA_HTML http://localhost:3016 .captures/matrix
```

A matriz cobre a lista padrão, um filtro, o detalhe aberto, a busca vazia e a segunda página, além das quatro abas de Selic meta e IPCA. As comparações usam 1440 e 390 pixels, em ambos os temas. A varredura de texto acrescenta 768 pixels e distingue excesso de altura de texto efetivamente cortado.

`pixels.py` compara os canais RGB sem tolerância para antialiasing. Diferenças de altura acrescentam pixels à área comparada. Requer Pillow. Os motivos das diferenças devem acompanhar os resultados; nenhuma máscara de exclusão é aplicada.

`port_styles.py`, que requer TinyCSS2, gera os arquivos com as regras da referência na ordem original, com as substituições do montador e a folha de produto. Os arquivos extraídos pertencem à apresentação; o script não lê dados financeiros nem participa do build de produção.

`approved-style-selectors.json` limita a extração às regras usadas pelo shell, catálogo e páginas de série. A ordem dos seletores e das declarações é conservada. Os controles menores que 44 pixels mantêm o tamanho visual; em apontadores imprecisos, apenas a área clicável cresce.

`live_numbers.py` lê a publicação pública vigente e calcula, independentemente da aplicação, vinte valores visíveis de Selic meta e IPCA. `live-capture.mjs` confronta esses resultados com o texto renderizado e captura catálogo e séries nos dois tamanhos e temas. Execute os artefatos gerados fora do diretório observado pelo servidor de desenvolvimento, ou utilize o build de produção.

A seleção de período exclui o dia do limite de calendário e inclui a última observação, sem inserir uma base sintética. O resumo compara fechamentos mensais dentro dessa janela; o gráfico de barras inclui também o primeiro movimento contra a observação anterior à janela.

`scratch_reference.py MOCK_SOURCE SCRATCH_DIRECTORY PUBLIC_CATALOG_JSON` copia os componentes do mock para um diretório novo fora do repositório, retira as seis séries indisponíveis e a derivação do IGP-M, substitui a referência ao CDI pela Selic e acrescenta a atribuição em português no cartão de qualidade. O catálogo público fornece os termos da licença; `mock_snapshot.py` conserva esses termos. O script executa o `build.py` da cópia, sem alterar estilos ou estruturas existentes. A referência congelada permanece intacta.

`period_fixture.mjs MOCK_SOURCE OUTPUT_FILE` exporta as observações e as respostas das funções do mock para as 164 janelas de 41 séries. O teste `period-fixture.test.mjs` compara a seleção completa, limites, extremos, posição e mudanças mensais. O arquivo JSON é um dado gerado.

`pixels.py CAPTURE_DIRECTORY FROZEN_CAPTURE_DIRECTORY` grava duas medidas percentuais por estado: `against_frozen` e `against_scratch`. Nenhum pixel é mascarado. `CAPTURE_SCREENS`, uma lista de nomes separados por vírgula, limita novas capturas aos estados alterados. Ao trocar o snapshot de comparação, remova o cache de build local antes de reconstruir a aplicação.

## Início, Painel, Comparar e Conectar

`scratch_public.py MOCK_SOURCE SAVED_COMPARISON_SOURCE SCRATCH_DIRECTORY PUBLIC_CATALOG_JSON` extends the same scratch builder, preserves the approved comparison calculation and applies the content changes documented in `docs/cruzeiro-telas-diferencas.md`. It writes `scratch-sha256.json`. `port_styles.py MOCK_SOURCE --public-only` extracts the overview and connection cascade without rewriting existing catalog or detail CSS; format the generated CSS with Prettier at 200 columns.

`capture-public.mjs REFERENCE_HTML CANDIDATE_ORIGIN OUTPUT_DIRECTORY` uses the same capture method for entry, overview, two comparison selections, API and MCP at 1440/390 in both themes, plus overflow scans at 768. `CAPTURE_SCREENS` restricts new captures. Run `pixels.py OUTPUT_DIRECTORY` for unmasked RGB comparisons.

`check-public.mjs CANDIDATE_ORIGIN OUTPUT_DIRECTORY [EXPECTED_JSON]` checks URL-backed selection, mode, period, indicator sets, access links and real MCP tool names. Without expectations it also captures loading, error, empty and partial previews and scans text at 1440/1355/768/390 in both themes. With expectations it verifies twenty live values and captures all six screens.

`public_numbers.py OUTPUT_DIRECTORY` independently computes twenty visible overview and comparison numbers from the public observations and real-interest Parquets. Pass its `expected.json` to `check-public.mjs` against an application configured with the same public release. No fixture values enter the production modules.

`stryker-public.config.json` scopes mutation testing to the comparison domain. With Stryker 9.4.0 installed in an external tooling directory, run `node TOOLING/node_modules/@stryker-mutator/core/bin/stryker.js run web/cruzeiro/test-support/stryker-public.config.json` from the repository root. It uses the Bun tests, two workers and a 95% threshold; generated sandboxes stay under `.stryker-public`, which is temporary and must not be published. Node 22 is required for this tooling; the application still runs with Bun.

## Conjunto de períodos

O repositório guarda cinco séries publicadas, desde 2023, em 20 janelas. O conjunto completo tem 164 janelas e fica só na máquina de quem confere, porque inclui séries que não podemos publicar e este repositório é público. Defina `DIRETORIO_EXTERNO` com um caminho absoluto fora do repositório:

```sh
bun web/cruzeiro/test-support/period_fixture.mjs MOCK_SOURCE "$DIRETORIO_EXTERNO/periodos.json" all
PERIOD_FIXTURE="$DIRETORIO_EXTERNO/periodos.json" bun test web/cruzeiro/domain/period-fixture.test.mjs
```

`PERIOD_FIXTURE` é opcional. Sem ela, o teste usa o conjunto do repositório.

Os dois scripts de captura aceitam um quarto argumento opcional com o HTML congelado. Cada estado começa com a referência recarregada, sem herdar filtros ou abas anteriores. A pasta de cada estado contém `frozen.png`, `reference.png` (cópia ajustada) e `candidate.png`. `pixels.py` preenche as duas colunas quando esses arquivos existem. A comparação em destaque usa quatro séries e `highlight=eur_brl`; clicar no nome da série alterna esse estado e a URL o conserva.

`review-browser.mjs ORIGEM DIRETORIO_DE_RESULTADOS [--resume]` cobre parâmetros inválidos, colunas repetidas, seleção de linhas, paginação desabilitada, destaque de quatro séries após recarregar e Menu ativo no telefone. A matriz de sobreposições usa 1440, 1355, 768 e 390 pixels, temas claro e escuro e contextos separados de mouse, toque e teclado. Ela grava listas e diálogos abertos em `open/` e geometria, cores, recorte de texto, foco, fechamento e bloqueio de rolagem em `measures.json`. `--resume` conserva apenas contextos completos e aprovados de `measures.json`; um contexto interrompido ou com falha é refeito. Também verifica o texto de página ausente e `noindex` em `/series/cdi` e `/nada`. `snapshot-reader-case.mjs` isola o leitor público em um processo para que os testes do dashboard não substituam seu módulo.

`measure-renewal.mjs` mede o que a renovação do cache e a troca de publicação custam às páginas, nos limites do pod de desenvolvimento (256 MiB sem swap e 30% de uma CPU, em um escopo do systemd). Execute-o em `web/`, depois de `bun run cruzeiro:build`: `bun cruzeiro/test-support/measure-renewal.mjs [SNAPSHOT_URL] [--fail-real-interest]` (a opção faz o intermediário responder 503 para a tabela de juro real). O site lê a publicação por um intermediário local que repassa os arquivos reais e pode trocar o `latest.json` para um segundo nome de publicação com os mesmos arquivos. O script visita cerca de 70 páginas diferentes (séries, ações e comparações), renova o cache a cada 40 s, troca a publicação no meio da execução e imprime o tempo de `/`, `/series`, `/acoes` e `/conectar` (com a publicação que ela mostra), o `/healthz` mais lento e o pico de memória do escopo. A medição usa `next start` sob Bun; a imagem usa `node server.js`. A porta de teste é 3937; ajuste `PORT` e `STUB_PORT` no script se estiver ocupada.
