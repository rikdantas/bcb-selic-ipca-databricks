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
