# Cruzeiro: séries indisponíveis nas telas públicas

CDI, CDI anualizado, IGP-M, IGP-DI, IGP-10 e IPC-Fipe permanecem fora do catálogo, busca, seletores e links. Suas páginas respondem como série não encontrada. A derivação IGP-M em 12 meses também não aparece. O catálogo usa as quantidades da publicação vigente, sem manter os totais ilustrativos.

| Tela ou controle                              | Texto anterior                                                          | Texto atual ou remoção                                                                                          |
| --------------------------------------------- | ----------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------- |
| Séries, segunda linha prioritária             | CDI anualizado                                                          | Selic — taxa anualizada                                                                                         |
| Séries, linhas e busca                        | CDI; CDI anualizado; IGP-M; IGP-DI; IGP-10; IPC-Fipe                    | Linhas removidas; nenhuma dessas séries é sugerida ou vinculada                                                 |
| Séries, família Inflação e camada ouro        | IGP-M em 12 meses                                                       | Removida; IPCA em 12 meses já ocupa a posição de inflação                                                       |
| Séries, detalhes da linha anualizada          | CDI anualizado                                                          | Selic — taxa anualizada, com origem e condição da Selic                                                         |
| Séries, ação Comparar do detalhe              | Série escolhida e CDI                                                   | Série escolhida e Selic                                                                                         |
| Série, cartão anualizado do resumo            | CDI anualizado                                                          | Selic — taxa anualizada; se a página já for da mesma série, o cartão é removido e o espaço é repartido          |
| Série, seletores Comparar com e Segunda linha | CDI; CDI anualizado; IGP-M; IGP-DI; IGP-10; IPC-Fipe; IGP-M em 12 meses | Opções removidas; IPCA em 12 meses é a comparação inicial, com Selic meta na página do próprio IPCA em 12 meses |
| Série, ação Comparar                          | Série atual e CDI                                                       | Série atual e Selic                                                                                             |
| Série, fórmulas de inflação e total anual     | Produto das taxas mensais do IGP-M                                      | Fórmula aplicada somente às inflações públicas disponíveis, como IPCA e INPC                                    |
| Gráficos, legendas e rótulos diretos          | CDI ou IGP-M                                                            | Selic ou IPCA conforme a série escolhida; nenhuma legenda das séries indisponíveis permanece                    |

Início, Painel, Comparar e Conectar exibem o conteúdo público. As ações pessoais apontam para `/app/acesso`, endereço reservado para a interface de contas, sem mensagem de salvamento.

As condições conhecidas de reutilização aparecem em português na aba de qualidade e origem. A ODbL exige crédito à fonte e a oferta, sob a mesma licença, de uma base feita com os dados quando ela é usada publicamente. Quando não há licença aberta confirmada, o aviso orienta consultar os termos da fonte antes de republicar. Uma condição desconhecida conserva o texto original do catálogo.

Os gráficos usam passos iguais nos eixos e casas decimais suficientes para representar exatamente cada marca. Os minigráficos mostram o valor atual no cabeçalho, sem repeti-lo abaixo do desenho. Os marcadores de ciclo usam círculos e hastes; números identificam os marcos quando as chamadas não cabem juntas.

## Substituições permitidas

| Série retirada | Destino na apresentação pública                                                                                  |
| -------------- | ---------------------------------------------------------------------------------------------------------------- |
| CDI            | Sem linha própria; as comparações de juros usam a Selic disponível.                                              |
| CDI anualizado | Selic — taxa anualizada na segunda linha prioritária e no resumo.                                                |
| IGP-M          | Sem linha própria; IPCA continua como inflação de referência. A derivação IGP-M em 12 meses também fica ausente. |
| IGP-DI         | Sem substituição individual; a linha é retirada.                                                                 |
| IGP-10         | Sem substituição individual; a linha é retirada.                                                                 |
| IPC-Fipe       | Sem substituição individual; a linha é retirada.                                                                 |

Baixar os dados no cabeçalho, Baixar a lista no catálogo, Baixar os dados no detalhe e na página da série, e Seguir a série na página da série levam a `/app/acesso`. Esses destinos conservam seus textos e não apresentam confirmação de uma operação pessoal concluída. Comparar continua usando as URLs públicas existentes.

As regras de calendário e números permanecem no módulo de domínio. O início do período é exclusivo, a última observação é inclusiva e não há base sintética; as mudanças do resumo usam somente fechamentos dentro da janela. A seleção dos pontos desenhados acompanha os intervalos do desenho. Os eixos conservam marcas com espaçamento uniforme; uma eventual correção de arredondamento não autoriza alterar a série ou os seus valores.

## Início, Painel, Comparar e Conectar

| Lugar                                                               | Texto ou item anterior                                                          | Texto ou item atual                                                                                      |
| ------------------------------------------------------------------- | ------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| Início, contagem de séries e fontes                                 | Totais da publicação ilustrativa                                                | Quantidades do catálogo público; Bacen e Focus agrupados como Banco Central                              |
| Painel, conjunto Juros                                              | Meta Selic; CDI anualizado; Selic — taxa anualizada; TLP; TR; expectativa Selic | CDI anualizado removido; Selic — taxa anualizada permanece uma vez; cinco cartões compartilham a largura |
| Painel, conjunto Inflação                                           | IPCA; IPCA em 12 meses; INPC; IGP-M; IPCA-15; IPC-Fipe                          | IGP-M e IPC-Fipe removidos; quatro cartões compartilham a largura                                        |
| Painel, calendário IPCA                                             | 2024, 2025, 2026                                                                | Os três anos terminando no ano da última observação pública                                              |
| Painel, publicação por fonte                                        | Quantidades e datas ilustrativas                                                | Contagens, estados e datas do catálogo e da publicação                                                   |
| Comparar, seleção inicial                                           | CDI; Euro; Dólar; IPCA                                                          | Meta Selic; Euro; Dólar; IPCA                                                                            |
| Comparar, linha e marcadores da referência                          | CDI                                                                             | Meta Selic, em cinza                                                                                     |
| Comparar, janela contra a referência                                | Contra o CDI                                                                    | Contra a Selic                                                                                           |
| Comparar, referência fora da seleção                                | CDI fora da seleção                                                             | Selic fora da seleção                                                                                    |
| Comparar, explicação da base                                        | CDI: produto de (1 + taxa diária/100), com fechamento mensal                    | Selic: meta publicada em cada mês                                                                        |
| Séries, opção final de "Linhas por página"                          | 41, o total da publicação ilustrativa                                           | O total de séries do filtro atual, que mostra todas de uma vez                                           |
| Comparar, rodapé do gráfico                                         | CDI em cinza é a referência                                                     | Selic é a referência; sem Selic selecionada: Adicione a Selic para usá-la como referência                |
| Comparar, cálculo das janelas e correlação                          | Histórias alinhadas no mês comum                                                | Mesmo cálculo, com as observações públicas e sem as séries retiradas                                     |
| Conectar, endereço de API e MCP                                     | https://cruzeiro.polarisfinance.com.br                                          | Origem pública da configuração; exemplo de produção: https://ofl.vanir.dev.br                            |
| Conectar, cabeçalho do exemplo                                      | Chave fictícia iniciada por cz*live*                                            | Authorization: Bearer SUA_CHAVE                                                                          |
| Conectar, nota do exemplo                                           | A chave acima é fictícia                                                        | Substitua SUA_CHAVE pela sua chave                                                                       |
| Conectar, data e resposta do exemplo                                | Data fixa, identificador ilustrativo e valor ilustrativo                        | Última observação Selic, identificador e valor da publicação pública                                     |
| Conectar MCP, Listar séries                                         | Listar séries                                                                   | list_series — Listar séries                                                                              |
| Conectar MCP, Ver uma série                                         | Ver uma série                                                                   | get_series — Ver uma série                                                                               |
| Conectar MCP, Ler valores                                           | Ler valores                                                                     | get_observations — Ler valores                                                                           |
| Conectar MCP, Listar tabelas                                        | Listar tabelas                                                                  | list_tables — Listar tabelas                                                                             |
| Conectar MCP, limite por chamada                                    | Limites e permissões da chave                                                   | get_observations lê até 500 valores por página; mesmos limites e permissões da chave                     |
| Conectar MCP, Ver a situação dos dados                              | Ver a situação dos dados                                                        | get_status — Ver a situação dos dados                                                                    |
| Salvar comparação; Baixar a tabela; Baixar os dados; Seguir a série | Operações pessoais ou acesso                                                    | /app/acesso, sem confirmação de salvamento                                                               |

Os limites documentados são 60 consultas por minuto, 10.000 por dia, 30 arquivos por hora e dez chaves ativas. Os máximos ajustáveis são 600, 100.000 e 300. O endpoint de observações da API aceita até 10.000 valores por página; a ferramenta MCP get_observations aceita até 500. Nenhuma dessas instruções fornece uma credencial.

A base 100 inclui o mês comum na borda inicial, inclusive quando ele antecede o limite de calendário. Essa base é necessária para calcular a variação, enquanto os gráficos históricos de uma série continuam usando o limite inicial exclusivo. As janelas de retorno podem consultar a história anterior à janela desenhada; a coluna Desde começa no primeiro mês comum de toda a história, como no desenho de comparação.

Quando a comparação inclui uma taxa de nível, o desenho usa “Variação” no resumo, nas janelas, na correlação e na dispersão. Esse comportamento permanece; “Retorno” é reservado às séries acumuladas e aos preços.

A dispersão corrige dois defeitos do desenho: os rótulos de Dólar e Euro são separados verticalmente quando colidem, e o eixo horizontal tem menos marcas no telefone para manter os números legíveis.

As razões exigem base positiva. Retornos mensais usam somente meses adjacentes; volatilidade e correlação com menos de dois retornos válidos mostram “dados insuficientes”. O total anual exige todos os meses do ano completo, ou de janeiro até o último mês publicado no ano corrente.

## Filtros suspensos

O Rodrigo marcou a faixa de filtros da tela Séries como "bug visual" em 14/12/2026. Os defeitos já existiam no mock aprovado em 13/12 e foram corrigidos de propósito:

| Antes                                                                    | Agora                                                                    |
| ------------------------------------------------------------------------ | ------------------------------------------------------------------------ |
| Abrir um filtro não fechava o outro; Esc e clique fora não fechavam nada | Um filtro aberto por vez; fecha com Esc, com a escolha e com clique fora |
| A seta ficava abaixo da linha do texto                                   | Seta centralizada com o texto                                            |
| Filtros com 36 px ao lado de uma busca com 43 px                         | Todos com 43 px                                                          |
| Só o texto abria a lista; a borda não respondia                          | O filtro inteiro responde                                                |

## Ações

Diferenças em relação à página aprovada das velas (`#acoes`, `#acao:<código>`, `#creditos`):

| Lugar                                     | Página aprovada                                              | Agora                                                                                                                                                                                       |
| ----------------------------------------- | ------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Dados                                     | Oito empresas inventadas (EXMA3 a EXMH3), preços de exemplo  | Preços reais diários da B3 (arquivos COTAHIST), lidos da tabela `mart_equity_daily` da publicação; a lista mostra os códigos da lista de acompanhamento que a tabela traz                   |
| Aviso de dados                            | "Preços de exemplo, inventados"                              | "Fonte: B3, arquivos COTAHIST; uso não comercial" e a data do último fechamento, na lista e na página da ação; a mesma frase nos créditos, com o link https://www.b3.com.br/                |
| Ação de abertura                          | EXMA3                                                        | PETR4                                                                                                                                                                                       |
| Nomes                                     | Nomes inventados                                             | Nome simples por código (por exemplo, "Petrobras PN"), de um mapa estático; só códigos da lista de acompanhamento aparecem                                                                  |
| Tabela sem a publicação                   | Não existia                                                  | Enquanto a publicação não traz a tabela, a lista e a página mostram o estado "Nenhum dado disponível"                                                                                       |
| Endereços                                 | `#acoes`, `#acao:CÓDIGO`, `#creditos`                        | `/acoes`, `/acoes/<código em minúsculas>`, `/creditos`                                                                                                                                      |
| Faixa de aprovação e quadro de comparação | Só na entrega para aprovação                                 | Não fazem parte do produto e não foram construídos                                                                                                                                          |
| Botão Comparar da página da ação          | Abre a comparação com a ação, o Dólar e o IPCA               | Igual: abre `/comparar` com `acao_<código>`, Dólar e IPCA selecionados; "Seguir a ação" leva a `/app/acesso`, como "Seguir a série"                                                         |
| Seletores                                 | Menu nativo (details)                                        | Mesmo seletor Base UI do restante do site; a ajuda "Como ler as velas" usa o Popover do Base UI                                                                                             |
| Linhas da lista                           | Linha inteira com papel de link                              | A linha inteira abre a ação ao clicar, e o nome é o link para teclado e leitores de tela                                                                                                    |
| Estado da tela                            | Em memória                                                   | Em memória na página; período, tipo, agrupamento e média não ficam na URL                                                                                                                   |
| Início do período                         | Data de corte incluída                                       | Igual, mas o corte usa o mesmo cálculo de meses do site (dia limitado ao fim do mês), sem estourar para o mês seguinte                                                                      |
| Primeiro dia de cada código               | Dia anterior inventado                                       | Sem dia anterior, usa a própria abertura como fechamento anterior                                                                                                                           |
| Setores                                   | Setores inventados                                           | Agrupamento nosso, em estilo B3 (Petróleo e gás, Bancos, Varejo...), em um mapa estático; não vem dos dados                                                                                 |
| Comparar com ações                        | A ação entra na comparação com o fechamento diário inventado | A ação entra com o último fechamento de cada mês (chave `acao_<código>` na URL, só códigos da lista de acompanhamento); o rodapé do gráfico cita "B3, arquivos COTAHIST; uso não comercial" |

## Minha conta, etapa 1: acesso e conta

As telas de acesso e de Minha conta seguem o congelado de 13/12 (`baixar-acesso`, `pedir`, `pendente`, `recusado`, `suspenso`, `receber-convite`, `conta`, `excluir-conta`, `conta-ultimo-dono`, `carregando`, `erro`). Diferenças e motivos:

| Tela                                                  | Congelado                                                | Site                                                                                           | Motivo                                                                                                                              |
| ----------------------------------------------------- | -------------------------------------------------------- | ---------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| Pedido enviado                                        | "Seu pedido foi enviado em 12 de dezembro de 2026."      | "Seu pedido foi enviado e está com o dono."                                                    | A API não devolve a data do pedido.                                                                                                 |
| Pedido em análise vindo de Baixar (`baixar-pendente`) | Tela própria com "Ver meu pedido" e "Voltar ao gráfico"  | A mesma tela Pedido enviado                                                                    | O destino é um só, `/app/acesso`, e o botão não informa de qual gráfico veio.                                                       |
| Entrar                                                | "Voltar ao gráfico"                                      | "Voltar" (volta à página anterior)                                                             | Idem.                                                                                                                               |
| Receber convite                                       | "Ana Costa convidou você ... até 19 de dezembro de 2026" | "O dono convidou você ... Convite de uso único, válido por 7 dias."                            | A API só confere o convite ao aceitar; não há consulta com quem convidou nem a validade. O botão entra e aceita, como no congelado. |
| Minha conta, último dono                              | "última dona", "Você é a última dona"                    | "último Dono", "última pessoa com papel de Dono"                                               | O cadastro não tem gênero.                                                                                                          |
| Minha conta, último dono                              | Aparece para todo dono assim que a conta abre            | Aparece quando a exclusão volta `last_owner`                                                   | A API não informa quantos donos existem; ela recusa a exclusão. Antes disso o dono vê a tela comum de conta.                        |
| Minha conta                                           | Sem botão de sair                                        | Cartão "Sair" só quando `CRUZEIRO_SIGN_OUT_URL` está definida (no cluster, `/oauth2/sign_out`) | O fim da sessão é da plataforma; sem o endereço dela o botão não existe.                                                            |
| Carregando e erro                                     | Telas Minhas chaves, com a aba Minhas chaves ativa       | Mesma estrutura e texto do corpo, com título Minha conta e a aba Minha conta ativa             | Nesta etapa ainda não existe a lista de chaves. O motivo técnico da falha não aparece na tela.                                      |
| Excluir conta definitivamente                         | Volta ao início                                          | Vai à saída da plataforma, se configurada, ou ao início                                        | A sessão da plataforma continua válida depois da exclusão.                                                                          |
| Barra lateral                                         | "Conta" quando há sessão                                 | Sempre "Entrar"                                                                                | O menu é comum às páginas públicas e não lê a sessão.                                                                               |
| "Minhas chaves" e "Ir para Pessoas"                   | Links                                                    | Levam a `/app/chaves` e `/app/admin/pessoas`                                                   | Telas das etapas seguintes; até lá a página não existe.                                                                             |

Sair limpa o cookie do site e volta ao início; a sessão do Keycloak continua, então o próximo Entrar é silencioso. Um logout completo depende de um redirecionamento pós-logout configurado no Keycloak, a fazer depois.
