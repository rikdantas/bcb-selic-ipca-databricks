# Pipeline SELIC x IPCA no Databricks

Pipeline de dados para consolidar as séries públicas SELIC diária e IPCA mensal
do Sistema Gerenciador de Séries Temporais do Banco Central do Brasil.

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
moderna (versão 0.205 ou superior).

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
