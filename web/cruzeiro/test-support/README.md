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

`port_styles.py APPROVED_RATE_CURVE_HTML --rate-pages` writes `app/reference-rate-pages.css` from the approved curve page. It takes the rules that at least two of the three interest rate pages use, listed in `rate-page-style-selectors.json`, in their original order. Rules without the page frame's class in the approved file get `:where(.curve-screen)` in front, which limits them to those pages without changing their weight in the cascade. Format the result with Prettier at 200 columns. Rules of a single page belong to that page's own style file: `port_styles.py APPROVED_BONDS_HTML --rate-pages bonds` writes `app/reference-bonds-page.css` with the rules of `.titles-screen` and the common rules listed in `bonds-page-style-selectors.json`, all limited to that page. `port_styles.py APPROVED_RATE_CURVE_HTML --rate-pages curve` writes `app/reference-curve-page.css` with the rules listed in `curve-page-style-selectors.json`. `port_styles.py APPROVED_COPOM_HTML --rate-pages copom` does the same for `app/reference-copom-page.css`, with `copom-page-style-selectors.json`.

`capture-public.mjs REFERENCE_HTML CANDIDATE_ORIGIN OUTPUT_DIRECTORY` uses the same capture method for entry, overview, two comparison selections, API and MCP at 1440/390 in both themes, plus overflow scans at 768. `CAPTURE_SCREENS` restricts new captures. Run `pixels.py OUTPUT_DIRECTORY` for unmasked RGB comparisons.

`check-public.mjs CANDIDATE_ORIGIN OUTPUT_DIRECTORY [EXPECTED_JSON]` checks URL-backed selection, mode, period, indicator sets, access links and real MCP tool names. Without expectations it also captures loading, error, empty and partial previews and scans text at 1440/1355/768/390 in both themes. With expectations it verifies twenty live values and captures all six screens.

`public_numbers.py OUTPUT_DIRECTORY` independently computes twenty visible overview and comparison numbers from the public observations and real-interest Parquets. Pass its `expected.json` to `check-public.mjs` against an application configured with the same public release. No fixture values enter the production modules.

`stryker-public.config.json` scopes mutation testing to the comparison domain. With Stryker 9.4.0 installed in an external tooling directory, run `node TOOLING/node_modules/@stryker-mutator/core/bin/stryker.js run web/cruzeiro/test-support/stryker-public.config.json` from the repository root. It uses the Bun tests, two workers and a 95% threshold; generated sandboxes stay under `.stryker-public`, which is temporary and must not be published. Node 22 is required for this tooling; the application still runs with Bun.

## Títulos do Tesouro

`bonds-fixture.mjs` executa as funções da página aprovada sobre as linhas dela e grava as linhas e as respostas em `domain/bonds-fixture.json`, que `bonds-fixture.test.mjs` compara com os módulos do site. O arquivo tem só cotações do Tesouro Direto, que são dados abertos (Tesouro Transparente, ODbL).

```sh
bun web/cruzeiro/test-support/bonds-fixture.mjs TITULOS_HTML web/cruzeiro/domain/bonds-fixture.json
```

`bonds_snapshot.py` monta, com os dados da mesma página, uma publicação local para a comparação visual de `/renda-fixa/titulos`. Requer Polars e o pacote `ofl` do repositório, que fornece o início da vigência de cada decisão do Copom. Nunca publique essa pasta.

```sh
PYTHONPATH=. python web/cruzeiro/test-support/bonds_snapshot.py TITULOS_HTML DIRETORIO_DE_SAIDA
bun web/cruzeiro/test-support/release-server.mjs DIRETORIO_DE_SAIDA 8766
```

`release-server.mjs` atende pedidos de partes de um arquivo, como o servidor de produção. O servidor simples do Python devolve sempre o arquivo inteiro e esconde o custo real de cada leitura.

`bond_day_files.py` escreve em `bond-day-files/` três tabelas inventadas, com os grupos de linhas do publicador, para `bonds-range-case.mjs` contar os pedidos de um dia. Só uma tabela com mais de 2 MB é lida em partes, por isso `large-parquet.mjs` aumenta as de teste sem mudar as linhas. Requer DuckDB.

```sh
PYTHONPATH=. python web/cruzeiro/test-support/bond_day_files.py web/cruzeiro/test-support/bond-day-files
```

`measure-bond-day.mjs DIRETORIO_DA_PUBLICACAO [DIAS]` mede a primeira visita a um dia, sem nada em cache, com e sem a fatia na ordem dos dias: tempo, pedidos e bytes. Execute com `taskset -c 0` para usar uma só CPU. Falha quando a pior visita passa de 2 segundos.

`measure-bonds-page.mjs ORIGEM` mede os dados que a página envia ao navegador, em um build de produção, e falha quando a abertura passa de 60 kB.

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

Os testes de interação de `components/catalog-controls.browser.test.mjs` ficam ao lado dos componentes e são opcionais no `bun test` comum. Com um build local iniciado, execute `CRUZEIRO_BROWSER_ORIGIN=http://localhost:3937 PLAYWRIGHT_MODULE=CAMINHO_DO_PLAYWRIGHT CHROMIUM_BINARY=CAMINHO_DO_CHROMIUM bun test cruzeiro/components/catalog-controls.browser.test.mjs` em `web/`. Eles verificam um único listbox nas três larguras (390/1000/1440), página 3 com cinco linhas e seguir/parar de seguir ao cruzar 900px sem recarregar. As respostas de conta são interceptadas no navegador; nenhuma mutação é enviada a um servidor de conta.

Na revisão da PR 159, a varredura das cópias responsivas também cobriu `CatalogDetail` (somente a cópia compacta pode abrir o drawer), `PanelLayout`/`PanelCalendar`, `ComparisonWindows`, `StockList` e a navegação do shell. As tabelas e calendários duplicam apresentação; filtros e ordenação das ações ficam no pai, e o seletor de janela da comparação existe somente na versão compacta. Não surgiu outro estado persistente ou portal duplicado além dos controles corrigidos.

Validação da revisão em 20/12/2026, contra o HEAD anterior `ed8ff9e475489328c91444a8f109b38cacbe6bd4`, com build de produção local e somente o snapshot público `https://ofl.vanir.dev.br`. Os processos foram executados diretamente sob os limites já aplicados pela fila. Em `web/`, `bun test` com os testes de navegador habilitados passou com 351 testes; os dois `tsc` (`web` e `cruzeiro`), lint e `cruzeiro:build` passaram. Uma execução adicional de `bun test` na raiz inclui `agents/` e falhou em três arquivos por ausência de `@inkwell/core`, sem relação com o código web.

Cada medida abaixo usa cinco contextos novos do Chromium, cache de navegador vazio, viewport de 900px de altura, tema claro e observação de `layout-shift` desde a navegação até depois da hidratação/fontes. O CLS usa a maior janela de sessão (intervalos de até 1s e duração de até 5s), sem eventos após entrada recente.

| Rota          | Largura | Mediana CLS | Máximo CLS |
| ------------- | ------: | ----------: | ---------: |
| `/series`     |     390 |    0.000000 |   0.000000 |
| `/comparar`   |     390 |    0.070976 |   0.070976 |
| `/renda-fixa` |     390 |    0.005613 |   0.005613 |
| `/series`     |    1440 |    0.072198 |   0.072198 |
| `/comparar`   |    1440 |    0.094494 |   0.094494 |
| `/renda-fixa` |    1440 |    0.000000 |   0.000000 |

As oito capturas de página inteira de `/series`, `/series/ipca`, `/comparar` e `/acoes`, em 390/1440, têm zero pixels RGB alterados contra esse HEAD (sem máscaras nem tolerância). O caso `/series?page=3&selected=none` muda intencionalmente de linhas 6–10 para 16–20 no telefone; selecionar uma linha preserva `page=3&size=5`. Os testes de interação cobrem a mudança de comportamento dos seletores e de seguir/parar de seguir. A geometria do título, valor, ações e resumo de IPCA é idêntica antes/depois da hidratação nas larguras 390/1000/1440; os scripts externos foram bloqueados na leitura anterior à hidratação, mantendo a revelação inline do streaming. A varredura de texto nesses estados não encontrou recorte.

## Curva de juros

`curve-fixture.mjs` executa as funções da página aprovada da curva sobre as linhas dela e grava as linhas e as respostas em `domain/curve-fixture.json`, que `curve-fixture.test.mjs` compara com os módulos do site. O arquivo do repositório tem só dados do Tesouro Direto, e o teste recusa nele qualquer contrato da B3.

```sh
bun web/cruzeiro/test-support/curve-fixture.mjs CURVA_HTML web/cruzeiro/domain/curve-fixture.json
```

Os dados da B3 não podem ser redistribuídos e nunca entram no repositório. Para a mesma comparação com eles, grave o arquivo em uma pasta de rascunho fora de qualquer repositório git (o script recusa outro destino) e indique-o na variável `CURVE_FIXTURE`, lida somente por esse teste:

```sh
bun web/cruzeiro/test-support/curve-fixture.mjs CURVA_HTML RASCUNHO/curva-di.json di
CURVE_FIXTURE=RASCUNHO/curva-di.json bun test web/cruzeiro/domain/curve-fixture.test.mjs
```

Com os dados da B3, o teste das frases de abertura aponta duas frases, uma em cada um de dois dias. Nelas há uma queda com meio ponto-base exato, que a página aprovada arredonda em direção a zero e o site, para longe de zero, como nas altas. É uma correção aceita; qualquer outra diferença é um defeito.

`curve_snapshot.py TITULOS_HTML PASTA` acrescenta as quatro tabelas das curvas à publicação local de `bonds_snapshot.py`, com contratos de DI e DAP inventados. Sirva a pasta com `release-server.mjs`. `measure-curve-day.mjs PASTA di` e `measure-curve-day.mjs PASTA tesouro` medem a primeira visita, com limite de 2 segundos, em cinco situações: publicação nova sem preparo, publicação preparada, dias antigos fixados, durante o preparo da publicação seguinte e depois de reiniciar. Mostram também quanto o preparo demora e quantos pedidos faz. `versioned-release.mjs` serve a mesma pasta como uma publicação nova, para as medições da curva e do Copom. `kept-reads.mjs` faz o papel do cache do Next, que não existe fora dele, e `measure-bonds-page.mjs` mede os dados enviados ao navegador.

`rate-page-data.mjs` serializa as páginas reais com React Flight, sem o enquadramento adicional do Next. `rate-page-addresses.mjs` exporta uma lista única de oito vistas e tetos por vista,
incluindo Curva implícita em cinco anos e duas reuniões distintas do Copom. Os tetos ficam cerca de 5% acima da medida, sempre até 60.000 bytes. O teste verifica também 1.250 dias decodificados
nas páginas de cinco anos e os limites de pedidos frios: 9 em Títulos com quatro títulos e dia antigo; 11 por fonte de Curva com quatro dias fixados.

`rate-weight-release.mjs` nunca lê publicações: inventa calendários, vencimentos, reuniões e lacunas por regras fixas. São 1.250 dias de Tesouro e 248 de futuros, 73 títulos e 86 contratos.
As taxas mudam todo dia pela fórmula de índice e identidade; inflação implícita e inclinações variam junto, com decimais longos calculados. Nenhuma observação é removida no transporte.
O builder usa `hyparquet-writer@0.16.11`, dependência apenas de desenvolvimento de `web/`, com o mesmo `hyparquet@1.31.3` do leitor.
Cada execução dos testes ou da medição de produção cria uma publicação numa pasta temporária, calcula a cobertura em memória e remove a pasta ao terminar.
Os arquivos usam grupos de 8.192 linhas, estatísticas de colunas e as ordens por título/dia e dia/título do publicador. Nenhuma tabela é versionada.
O CI executa o builder e o leitor real somente com Bun. Após o build, execute `bun web/cruzeiro/test-support/rate-page-weight-production.mjs` na raiz:
um servidor verifica a mesma lista com `measure-bonds-page.mjs`, incluindo o enquadramento do Next e os tetos por vista. Para medir outros endereços (limite absoluto de 60 kB):

```sh
bun web/cruzeiro/test-support/measure-bonds-page.mjs ORIGEM '/renda-fixa/curva' '/renda-fixa/curva?view=many' '/renda-fixa/curva?source=tesouro&period=5A'
```

## Copom

`copom-fixture.mjs` executa as funções da página aprovada do Copom sobre as linhas inventadas de `made-up-copom.mjs` e grava as linhas e as respostas, para comparação com os módulos do site. Nenhuma taxa, preço ou quantidade desse arquivo vem da B3 ou do Focus:

```sh
bun web/cruzeiro/test-support/copom-fixture.mjs COPOM_HTML web/cruzeiro/domain/copom-fixture.json
```

As linhas da própria página aprovada têm dados da B3, que não podem ser redistribuídos e nunca entram no repositório. Com `approved` no fim do comando, o script usa essas linhas e recusa um destino dentro de qualquer repositório git. `copom-fixture.test.mjs` lê outro arquivo quando `COPOM_FIXTURE` traz o caminho dele:

```sh
bun web/cruzeiro/test-support/copom-fixture.mjs COPOM_HTML RASCUNHO/copom.json approved
COPOM_FIXTURE=RASCUNHO/copom.json bun test web/cruzeiro/domain/copom-fixture.test.mjs
```

`copom_snapshot.py TITULOS_HTML COPOM_HTML PASTA` acrescenta as tabelas do Copom à publicação local de `bonds_snapshot.py`: a pesquisa Focus e as decisões da página aprovada, que são dados abertos, e contratos e opções inventados. O dia 20/05/2026 fica sem opções, 21/05/2026, quase sem negócios, e 21/09/2026, com um ajuste que não explica os contratos. Com `--open-only`, a publicação sai sem as tabelas da B3. Sirva a pasta com `release-server.mjs`. `measure-copom-day.mjs PASTA` mede o que o visitante espera, com limite de 2 segundos, em cinco situações: publicação nova sem preparo, publicação preparada, dias antigos, durante o preparo da publicação seguinte e depois de reiniciar. Também falha quando as três tabelas lidas inteiras passam de 240 kB. `measure-bonds-page.mjs ORIGEM /renda-fixa/copom` mede os dados enviados ao navegador.
