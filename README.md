# Atividade BigData Docker

**Alunos:** Matheus Guerios de Oliveira, Ana Flávia, Eduardo Augusto Giazzoni, João Esequiel Hunhoff Filho e Yago Nathan de Mattos

## Tecnologias utilizadas

### Docker Desktop

Plataforma que cria containers, ambientes isolados que simulam maquinas independentes dentro do próprio computador. Cada container tem seu próprio sistema operacional Linux, processos e rede, mas compartilha o kernel do Windows via WSL2 (Windows Subsystem for Linux 2). Isso permite simular um cluster de maquinas sem hardware adicional.

### Apache Hadoop 3.2.1

Sistema responsável pelo armazenamento distribuído dos dados via HDFS (Hadoop Distributed File System). O Hadoop divide arquivos em blocos e os distribui entre os nós do cluster, mantendo copias para tolerância a falhas.

* NameNode: coordenador do cluster. Sabe onde cada bloco esta, mas não armazena dados.
* DataNode: nos que armazenam os blocos de dados. Com replicação 2, cada bloco existe em 2 DataNodes.

### Apache Spark 3.5.0

Motor de processamento distribuído. Le dados do HDFS, executa transformações em memoria e suporta múltiplos formatos de dados. E muito mais rápido que o MapReduce tradicional por processar dados em RAM.

---

## Imagens Docker utilizadas

Imagens são moldes prontos que contém o sistema operacional e os programas já instalados. Foram baixadas automaticamente do Docker Hub ao rodar o cluster pela primeira vez.

| Imagem                                          | Container             | Função                    |
| ----------------------------------------------- | --------------------- | ------------------------- |
| bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8 | namenode              | Coordenador do HDFS       |
| bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8 | datanode1 e datanode2 | Armazenamento distribuído |
| apache/spark:3.5.0                              | spark                 | Processamento com PySpark |

---

## Arquitetura do cluster

O cluster foi composto por 4 containers conectados em uma rede Docker interna chamada bigdata:

| Container | Função                | Porta       |
| --------- | --------------------- | ----------- |
| namenode  | Coordenador do HDFS   | 9870        |
| datanode1 | Armazenamento - No 1  | 9864        |
| datanode2 | Armazenamento - No 2  | 9864        |
| spark     | Processamento PySpark | 8081 / 7077 |

---

## Arquivos do projeto

### docker-compose.yml

Define a estrutura do cluster: quais containers existem, quais imagens usar, portas e rede. E a planta baixa do ambiente.

### hadoop.env

Variáveis de configuração do Hadoop compartilhadas entre os containers:

* fs.defaultFS: endereço do NameNode na rede interna (hdfs://namenode:9000)
* staticuser: usuário padrão de acesso ao HDFS
* dfs.replication=2: cada bloco de dado terá 2 copias, uma em cada DataNode

### dados_vendas.csv

Arquivo de dados de vendas com 50 registros (novembro de 2024), colunas: data, produto, preço, categoria, cidade e quantidade. Único arquivo criado manualmente. Os formatos JSON e Parquet foram gerados automaticamente pelo Spark a partir dele.

### processar.py

Script Python executado pelo Spark. Realizou:

* Leitura do CSV do HDFS
* Calculo da coluna total (preço x quantidade)
* Conversão e salvamento em JSON no HDFS
* Conversão e salvamento em Parquet no HDFS
* Benchmark de leitura dos 3 formatos com medição de tempo
* Agrupamento por categoria com soma de receita

### benchmark_loop.py

Script de teste de resiliência. Executou 6 leituras consecutivas do Parquet com intervalo de 8 segundos, enquanto um DataNode era parado e reiniciado manualmente em outra janela do terminal.

---

## Execução passo a passo

### 1. Subir o cluster

```bash
docker compose up -d
```

Criou a rede, baixou as imagens e iniciou os 4 containers em segundo plano.

### 2. Criar pasta no HDFS

```bash
docker exec namenode hdfs dfs -mkdir -p /dados
```

Criou a pasta /dados dentro do sistema de arquivos distribuído do Hadoop.

### 3. Copiar o CSV para o container

```bash
docker cp dados_vendas.csv namenode:/tmp/dados_vendas.csv
```

Copiou o arquivo do Windows para dentro do container namenode.

### 4. Enviar o CSV para o HDFS

```bash
docker exec namenode hdfs dfs -put /tmp/dados_vendas.csv /dados/
```

Moveu o arquivo para o HDFS. A partir daqui os dados estão distribuídos em blocos entre os DataNodes com 2 copias de cada bloco.

### 5. Ajustar permissoes

```bash
docker exec namenode hdfs dfs -chmod 777 /dados
```

Necessário porque a pasta foi criada pelo usuário root e o Spark roda como usuário spark. Sem isso o Spark conseguia ler, mas não escrever no HDFS.

### 6. Executar o processamento

```bash
docker cp processar.py spark:/tmp/processar.py
docker exec spark /opt/spark/bin/spark-submit /tmp/processar.py
```

Copiou o script para o container e executou via spark-submit.

### 7. Teste de resiliencia

```bash
docker cp benchmark_loop.py spark:/tmp/benchmark_loop.py
docker exec spark /opt/spark/bin/spark-submit /tmp/benchmark_loop.py
```

Executado em paralelo com uma segunda janela. Nas rodadas 3-4 o datanode2 foi parado (`docker stop datanode2`) e nas rodadas 5-6 foi restaurado (`docker start datanode2`).

---

## Resultados

### Conversão de formatos

| Operação          | Formato | Tempo                                 |
| ----------------- | ------- | ------------------------------------- |
| Leitura inicial   | CSV     | 3,49s (inclui inicialização do Spark) |
| Escrita           | JSON    | 0,39s                                 |
| Escrita           | Parquet | 0,53s                                 |
| Leitura benchmark | CSV     | 0,218s                                |
| Leitura benchmark | JSON    | 0,187s                                |
| Leitura benchmark | Parquet | 0,206s                                |

### Receita por categoria

| Categoria   | Receita Total (R$) |
| ----------- | -----------------: |
| Eletrônicos |          26.415,70 |
| Casa        |           7.848,20 |
| Esportes    |           4.128,60 |
| Vestuário   |           1.528,70 |
| Acessórios  |           1.079,50 |
| Livros      |             857,50 |

### Teste de resiliência

| Rodada | Cenário              | Tempo   |
| ------ | -------------------- | ------- |
| 1      | Cluster completo     | 2,792s  |
| 2      | Cluster completo     | 0,188s  |
| 3      | datanode2 parado     | 60,218s |
| 4      | datanode2 parado     | 6,314s  |
| 5      | datanode2 restaurado | 0,184s  |
| 6      | datanode2 restaurado | 0,134s  |

| Métrica                    | Valor   |
| -------------------------- | ------- |
| Media com cluster completo | 1,490s  |
| Media com no em falha      | 33,266s |
| Media após restauração     | 0,159s  |
| Impacto da falha           | +2.132% |

---

## Analise dos resultados

**Rodada 3 (60s):** Quando o datanode2 foi parado, o Spark tentou acessar os blocos naquele no, aguardou o timeout de conexão e só então buscou os dados no datanode1 via replicação. Os dados não foram perdidos.

**Rodada 4 (6s):** Após o timeout, o NameNode marcou o datanode2 como indisponível. O Spark já sabia buscar tudo no datanode1 diretamente, sem novo timeout.

**Rodadas 5-6 (0,15s):** Com o datanode2 restaurado, o cluster voltou ao desempenho normal.

**Formatos:** Com apenas 50 registros as diferenças entre CSV, JSON e Parquet são mínimas. As vantagens do Parquet aparecem em datasets grandes (gigabytes), onde a compressão e o acesso colunar reduzem drasticamente o volume lido do disco.

---

## Interface do Hadoop (localhost:9870)

A interface web confirmou o funcionamento correto do cluster:

* NameNode ativo na porta 9000, versão 3.2.1, Safemode desligado
* 9 arquivos e diretórios no HDFS, 3 blocos replicados
* datanode1 e datanode2 In service com 3 blocos cada
* Pasta /dados com 3 entradas: dados_vendas.csv, vendas_json e vendas_parquet
* CSV com replicação 2 confirmando distribuição entre os dois DataNodes
