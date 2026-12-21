Merge de `origin/main` (`3f0fc17`) e correção `782e37f`: subsets únicos do #160, fallback Arial métrico, avanço/símbolos de Geist Mono corrigidos; preservados prioridade, sparklines visíveis e busca adiada.
Produção local, snapshot `20261221T031657Z`, 300m/384 MiB sem swap; navegador frio, servidor aquecido; 3 rodadas/rota/perfil; celular 390×844, CPU 4×, 1,6 Mbps/150 ms via CDP; desktop 1440×900.
Ordem das rotas: `/`, `/series`, `/series/ipca`, `/acoes`, `/acoes/petr4`, `/renda-fixa`, `/comparar`, `/renda-fixa/NTN-B%3A2035-05-15`; valores abaixo são medianas antes→depois em ms.
LCP desktop | 60→76 | 296→236 | 68→220 | 180→244 | 68→764 | 64→108 | 172→392 | 48→52.
LCP celular | 584→576 | 728→616 | 620→620 | 584→568 | 600→600 | 588→600 | 612→608 | 600→600.
CLS desktop: `/series` 0,0000408→0 e `/renda-fixa` 0→0; `/comparar` 0,0955704→0,0944983; demais →0. Celular sem aumento: máximo 0,058713; `/renda-fixa` 0,005125. INP da busca: máximas medianas desktop 32→24 ms, celular 56→48 ms.
Pixels: 24 pares, 8 rotas em 1440 claro/escuro e 390 claro, zero pixels alterados, nenhuma exceção; 337 testes passaram, incluindo cobertura das fontes, menus, período, ordenação e busca.
Todas as metas medidas atingidas; alguns LCPs desktop aumentaram. O zero não é garantido com atraso artificial de 400 ms nas fontes. Evidências, bytes por tipo/rota, hashes e CSV: `/home/rodrigo/scratch/ofl-cruzeiro/lcp-r2/` (`medians.csv`, `metrics.json`, `pixels.json`); main também registrou CLS 0,0722 na primeira passagem de `/series`.
