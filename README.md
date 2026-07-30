# Pipeline SELIC x IPCA no Databricks

Pipeline de dados para consolidar as séries públicas SELIC diária e IPCA mensal
do Sistema Gerenciador de Séries Temporais do Banco Central do Brasil.

## Arquitetura

```text
SGS/BCB
  │
  ├── script Python local (retry, backoff e validação)
  ▼
selic.json + ipca.json
  │
  ├── upload imutável pela CLI
  ▼
Unity Catalog Volume
  │
  ├── Auto Loader + checkpoint
  ▼
Bronze Delta (contrato bruto como string)
  │
  ├── tipagem, qualidade, deduplicação e MERGE
  ▼
Silver Delta (uma tabela por série)
  │
  ├── composição mensal, fórmula de Fisher e MERGE
  ▼
Gold Delta (uma linha por mês)
```

As três camadas são orquestradas por um Databricks Workflow serverless definido
como código em `databricks.yml`. A extração ocorre fora do Databricks porque o
Free Edition restringe o acesso de saída à API do BCB.

## Pré-requisitos

- Python 3.10 ou superior;
- Databricks Free Edition com Unity Catalog;
- Databricks CLI moderna, versão 1.9.0 ou superior;
- Git e um shell compatível com Bash para o upload automatizado.

## Reprodução do zero

1. Clone o repositório e entre na pasta do projeto.
2. Crie o ambiente virtual, instale a única dependência local e rode os testes:

   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   python -m pip install -r requirements.txt
   python -m unittest discover -v
   ```

3. No Catalog Explorer, crie o schema `bcb_case` e o Volume gerenciado
   `landing` no catálogo padrão do workspace.
4. Instale a Databricks CLI e autentique um perfil:

   ```bash
   databricks auth login \
     --host https://<url-do-workspace> \
     --profile bcb-case
   ```

5. Extraia os dados e anote a pasta `<execution_id>` exibida no log:

   ```bash
   python extract/extract_bcb.py
   ```

6. Envie o snapshot ao Volume:

   ```bash
   scripts/upload_to_volume.sh \
     --catalog <catalogo-do-workspace> \
     --profile bcb-case \
     data/raw/<execution_id>
   ```

7. Valide, publique e execute o Workflow:

   ```bash
   databricks bundle validate --profile bcb-case \
     --var="catalog=<catalogo-do-workspace>"

   databricks bundle deploy --profile bcb-case \
     --var="catalog=<catalogo-do-workspace>"

   databricks bundle run bcb_pipeline --profile bcb-case
   ```

Os valores padrão de schema, Volume e período já são `bcb_case`, `landing` e
2020–2024. Para usar nomes diferentes, informe também `--var="schema=..."` e
`--var="volume=..."` no `validate` e no `deploy`. As seções seguintes detalham
cada etapa e suas decisões técnicas.

## Objetos do Unity Catalog

O ambiente foi preparado no Databricks Free Edition pelo Catalog Explorer, sem
necessidade de compute:

- catálogo: catálogo padrão do workspace;
- schema: `bcb_case`;
- Volume gerenciado: `landing`;
- caminho do Volume:
  `/Volumes/<catalogo-do-workspace>/bcb_case/landing`.

### Criação pelo Catalog Explorer

1. Abrir **Catalog** e selecionar o catálogo do workspace.
2. Selecionar **Create schema** e criar `bcb_case`.
3. Abrir o schema `bcb_case`.
4. Selecionar **Create > Volume**.
5. Escolher **Managed volume** e criar `landing`.

Os nomes do catálogo e demais objetos serão parâmetros do pipeline, evitando
valores específicos de um workspace no código.

## Extração local

O script local consulta as séries públicas 11 (SELIC diária) e 433 (IPCA
mensal) do SGS/BCB. Ele aplica timeout, retentativas com backoff exponencial,
valida o payload e só publica a pasta da execução depois que os dois arquivos
estiverem completos.

### Preparação

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

### Execução

O período padrão é de 01/01/2020 a 31/12/2024:

```bash
python extract/extract_bcb.py
```

Para informar outro período:

```bash
python extract/extract_bcb.py \
  --start-date 01/01/2020 \
  --end-date 31/12/2024
```

Cada execução cria uma pasta UTC imutável:

```text
data/raw/<execution_id>/
├── selic.json
└── ipca.json
```

O diretório `data/raw/` é ignorado pelo Git. Os arquivos devem ser enviados ao
Volume preservando a pasta `<execution_id>`.

### Testes

```bash
python -m unittest discover -v
```

Os testes não chamam a API real. As respostas HTTP são simuladas para validar
sucesso, timeout, JSON inválido, payload vazio, campos obrigatórios, retries e
publicação consistente dos arquivos.

## Upload para o Volume

O upload manual pelo Catalog Explorer é o caminho de contingência. Para uma
execução reproduzível, o projeto também fornece automação pela Databricks CLI
moderna (versão 1.9.0 ou superior).

Há dois passos de configuração por ambiente que não podem ser descobertos pelo
repositório: a URL do workspace e o nome do catálogo. A autenticação OAuth
também exige consentimento do usuário no primeiro acesso. Depois desse setup,
extração e upload são executados integralmente por linha de comando.

### Instalação e autenticação

Instale a CLI seguindo a
[documentação oficial](https://docs.databricks.com/aws/en/dev-tools/cli/install).
Não instale o pacote Python legado `databricks-cli`.

Autentique interativamente com OAuth, usando a URL exibida no navegador ao
abrir seu workspace:

```bash
databricks auth login \
  --host https://<url-do-workspace> \
  --profile bcb-case
```

O login abre o navegador e a CLI administra tokens de curta duração. Nenhuma
credencial deve ser armazenada no repositório.

### Upload automatizado

```bash
scripts/upload_to_volume.sh \
  --catalog <catalogo-do-workspace> \
  --profile bcb-case \
  data/raw/<execution_id>
```

O script:

- valida a existência de `selic.json` e `ipca.json`;
- valida o acesso ao Volume;
- usa o `execution_id` da pasta local no destino;
- recusa sobrescrever um snapshot remoto;
- lista os arquivos depois do upload.

Destino:

```text
/Volumes/<catalogo-do-workspace>/bcb_case/landing/<execution_id>/
```

O script trata os snapshots como imutáveis. Se o mesmo `execution_id` já existir
no Volume, ele termina com erro em vez de sobrescrever os arquivos.

## Camada Bronze

A Bronze usa Databricks Auto Loader para ingerir somente arquivos ainda não
registrados nos checkpoints. Cada série possui tabela e checkpoint próprios:

| Série | Filtro de arquivo | Tabela | Checkpoint |
|---|---|---|---|
| SELIC (11) | `selic.json` | `bronze_selic` | `_checkpoints/bronze_selic` |
| IPCA (433) | `ipca.json` | `bronze_ipca` | `_checkpoints/bronze_ipca` |

As tabelas são Delta gerenciadas no Unity Catalog. Os campos `data` e `valor`
permanecem como strings; tipagem e regras de negócio pertencem à Silver.

Colunas da Bronze:

- `data` e `valor`: conteúdo bruto do BCB como string;
- `codigo_serie` e `nome_serie`: identificação da fonte;
- `arquivo_origem` e `caminho_origem`: linhagem do arquivo;
- `data_ingestao`: timestamp técnico da carga;
- `dados_resgatados`: conteúdo inesperado preservado pelo Auto Loader.

O notebook `notebooks/01_bronze.py` recebe os parâmetros `catalog`, `schema` e
`volume`. A leitura usa JSON multiline, schema explícito, `pathGlobFilter` e
`Trigger.AvailableNow()`. Cada execução processa os arquivos chegados desde o
último checkpoint e termina.

### Validação incremental

A primeira execução carregou o snapshot completo. Uma segunda execução, sem
novo upload, preservou as contagens e reportou zero novas linhas:

| Tabela | Total após 1ª execução | Total após 2ª execução | Novas na 2ª |
|---|---:|---:|---:|
| `bronze_selic` | 1.255 | 1.255 | 0 |
| `bronze_ipca` | 60 | 60 | 0 |

Ambas foram confirmadas no Unity Catalog como tabelas gerenciadas no formato
Delta, com `data` e `valor` armazenados como `STRING`.

## Camada Silver

A Silver converte o contrato bruto, valida as conversões, deduplica a origem e
consolida os dados por `MERGE`:

| Tabela | Grão | Chave de negócio |
|---|---|---|
| `silver_selic` | uma observação diária da SELIC | `data_referencia` |
| `silver_ipca` | uma observação mensal do IPCA | `data_referencia` |

`data_referencia` é armazenada como `DATE` e `valor` como `DECIMAL(18,6)`.
Datas, valores nulos/inválidos ou dados resgatados pelo Auto Loader causam falha
explícita. Se houver mais de uma versão para a mesma chave, vence a de ingestão
mais recente; o caminho do arquivo resolve empates deterministicamente.

O `MERGE` insere chaves novas e atualiza somente quando o valor mudou. Assim,
uma reexecução idêntica não produz inserts nem updates:

| Tabela | 1ª execução | 2ª execução | Total | Chaves distintas |
|---|---:|---:|---:|---:|
| `silver_selic` | 1.255 inserts | 0 inserts / 0 updates | 1.255 | 1.255 |
| `silver_ipca` | 60 inserts | 0 inserts / 0 updates | 60 | 60 |

As colunas `arquivo_origem`, `caminho_origem`, `data_ingestao_origem` e
`data_atualizacao` preservam a linhagem da versão consolidada.

## Camada Gold

A tabela `gold_selic_ipca_mensal` possui grão de **um mês de referência** e
chave `mes_referencia`. Para 2020–2024, são esperadas exatamente 60 linhas.

A série 11 representa uma taxa percentual ao dia, enquanto a série 433
representa variação percentual ao mês. Por isso, a média diária pedida no case
é exposta como métrica, mas o juro real usa a SELIC composta no mês:

```text
selic_media_diaria_pct =
  média aritmética das taxas SELIC diárias do mês

selic_acumulada_mes_pct =
  100 × (produto(1 + selic_dia_pct / 100) - 1)

juro_real_mes_pct =
  100 × ((1 + selic_acumulada_mes_pct / 100)
         / (1 + ipca_mes_pct / 100) - 1)
```

O juro real usa a fórmula de Fisher, em vez da aproximação por subtração. Os
acumulados móveis de 12 meses também usam composição de fatores. Como o
requisito não identifica qual taxa deve ser acumulada, a Gold entrega:

- `selic_acumulada_12m_pct`;
- `ipca_acumulado_12m_pct`;
- `juro_real_acumulado_12m_pct`.

Os primeiros 11 meses ficam nulos intencionalmente, pois ainda não existe uma
janela completa de 12 meses. As métricas são persistidas como
`DECIMAL(20,10)`; arredondamentos adicionais devem ocorrer somente no consumo.

### Validação da Gold

| Execução | Inserts | Updates | Total | Meses distintos | Janelas 12m nulas |
|---|---:|---:|---:|---:|---:|
| Primeira | 60 | 0 | 60 | 60 | 11 |
| Segunda | 0 | 0 | 60 | 60 | 11 |

O `MERGE` usa `mes_referencia` e só atualiza quando alguma métrica calculada
muda.

## Qualidade de dados

As validações levantam `DataQualityError` (ou uma especialização por camada).
Como a exceção não é capturada pelos notebooks, qualquer violação encerra a
task com erro e impede a execução das camadas dependentes no Workflow.

| Camada | Regra que causa falha |
|---|---|
| Bronze | tabela vazia ou `data`/`valor` nulos ou vazios |
| Silver | origem vazia, conversão inválida ou dado resgatado pelo Auto Loader |
| Silver | chave/valor nulo ou chave de negócio duplicada após o `MERGE` |
| Silver | SELIC fora de 0% a 5% ao dia ou IPCA fora de -20% a 20% ao mês |
| Gold | mês ausente, duplicado ou quantidade diferente dos 60 meses esperados |
| Gold | métrica mensal nula ou disponibilidade inconsistente das janelas de 12 meses |

As faixas da Silver são inclusivas e deliberadamente amplas. Elas servem como
alarme para erro de unidade, sinal ou origem, sem tentar impor uma regra
econômica definitiva. As mensagens das novas validações reutilizáveis incluem o
nome da regra, a quantidade de violações e uma amostra de até cinco registros.
Não são usados `assert`, pois ele pode ser desabilitado pelo interpretador.

Após a inclusão das faixas, uma nova execução serverless validou 1.255 chaves
SELIC e 60 chaves IPCA, com zero violações, inserts e updates nas duas tabelas.

## Workflow e deploy

O arquivo `databricks.yml` define um Databricks Asset Bundle com um job
serverless e três tasks dependentes:

```text
bronze → silver → gold
```

O Bundle sincroniza somente `notebooks/` e `src/`. URL do workspace, usuário e
credenciais não são versionados; eles vêm do perfil local autenticado na CLI.
Para validar, publicar e executar:

```bash
databricks bundle validate --profile <perfil>
databricks bundle deploy --profile <perfil>
databricks bundle run bcb_pipeline --profile <perfil>
```

O job possui os parâmetros `catalog`, `schema`, `volume`, `start_month` e
`end_month`. Os padrões reproduzem este case, mas podem ser substituídos no
deploy por variáveis do Bundle:

```bash
databricks bundle deploy --profile <perfil> \
  --var="catalog=workspace,schema=bcb_case,volume=landing"
```

O job limita a concorrência a uma execução para impedir que dois processos
escrevam simultaneamente nas mesmas tabelas e checkpoints.

Parâmetros diferentes também podem ser fornecidos no momento da execução do job
já implantado:

```bash
databricks bundle run bcb_pipeline --profile <perfil> \
  --params catalog=<catalogo>,schema=<schema>,volume=<volume>
```

### Validação do Workflow

O Bundle foi validado, implantado e executado no Databricks Free Edition. Uma
única execução serverless concluiu as três tasks em ordem:

| Task | Resultado da reexecução |
|---|---|
| Bronze | 1.255 linhas SELIC e 60 IPCA; zero entradas novas e zero inválidos |
| Silver | mesmas 1.255 e 60 chaves; zero inserts, updates e violações |
| Gold | 60 meses distintos; zero inserts/updates e 11 janelas 12m nulas |

As consultas, resultados da carga inicial e comparação de duas execuções
consecutivas estão em [`evidence/README.md`](evidence/README.md).

## Idempotência por camada

- **Bronze:** o Auto Loader registra cada arquivo no checkpoint exclusivo da
  série. Um arquivo já processado não é ingerido novamente.
- **Silver:** o `MERGE` usa `data_referencia` como chave. Novas datas são
  inseridas e uma chave existente só é atualizada se `valor` mudou.
- **Gold:** o `MERGE` usa `mes_referencia`. Um mês só é atualizado quando pelo
  menos uma das métricas calculadas mudou.

O landing é imutável: cada extração recebe um novo `execution_id` e o upload
recusa sobrescrita. Isso preserva a rastreabilidade sem comprometer a
idempotência das tabelas analíticas.

## Estratégia de backfill

1. Execute a extração local para o intervalo histórico desejado. Isso cria uma
   nova pasta de snapshot, sem alterar arquivos anteriores.
2. Envie a nova pasta ao mesmo Volume. O Auto Loader consumirá apenas os
   arquivos ainda não registrados nos checkpoints.
3. Execute o Workflow. A Silver deduplica as chaves recebidas e o `MERGE`
   insere datas ausentes ou atualiza valores corrigidos.
4. Recalcule a Gold para o **horizonte analítico completo**, não apenas para o
   trecho extraído. Para este case, mantenha `start_month=2020-01-01` e
   `end_month=2024-12-01`.

Separar o intervalo da extração do horizonte da Gold é importante: uma correção
histórica pode alterar os acumulados dos 11 meses seguintes. Para ampliar o
horizonte além de 2024, carregue primeiro todos os meses adicionais e então
execute:

```bash
databricks bundle run bcb_pipeline --profile <perfil> \
  --params start_month=2020-01-01,end_month=<novo-ultimo-mes>
```

## Limitações e interpretação

- O pipeline foi dimensionado para o recorte fechado de 2020–2024. A validação
  Gold exige todos os meses do horizonte informado e falha diante de lacunas.
- A “taxa acumulada em 12 meses” é ambígua no enunciado. Por isso, a Gold
  entrega SELIC, IPCA e juro real acumulados em 12 meses, sempre por composição
  de fatores.
- A média diária da SELIC é mantida como métrica solicitada, mas não é
  comparada diretamente ao IPCA mensal. O juro real usa a SELIC composta no mês
  e a fórmula de Fisher.
- Os primeiros 11 acumulados móveis são nulos por desenho, pois não há uma
  janela completa de 12 meses.
- As faixas plausíveis são alarmes operacionais amplos, não previsões nem
  limites econômicos definitivos.
- O script de extração sempre baixa as duas séries. Em um backfill muito grande,
  os limites de consulta da API do BCB podem exigir divisão em intervalos
  menores, cada um publicado como snapshot independente.
