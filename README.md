# ⚡ IoT Smart Grid Telemetry Streaming Pipeline

## 📖 Sobre o Projeto
Este projeto simula uma arquitetura completa de engenharia de dados e IoT (Internet of Things) aplicada a redes elétricas inteligentes (Smart Grids). Ele estabelece um pipeline de streaming em tempo real que captura, enfileira, processa e armazena dados de telemetria de sensores de borda acoplados a transformadores.

O foco principal é garantir o desacoplamento, a escalabilidade e a resiliência na entrega das mensagens, simulando um ambiente de produção crítico.

## 🏗️ Arquitetura e Fluxo de Dados
1. **Edge (Produtor):** Um script em Python simula as leituras de um sensor IoT acoplado a um transformador, gerando dados de voltagem, corrente, temperatura e status de alerta.
2. **Mensageria (Broker):** Os dados são enviados para um cluster **Apache Kafka** (gerenciado pelo Zookeeper) operando em contêineres Docker, garantindo que nenhum dado seja perdido caso o banco de dados fique indisponível.
3. **Consumo e ETL:** Um segundo script Python atua como consumidor contínuo, extraindo os eventos do tópico do Kafka em tempo real, realizando o parse do JSON e estruturando os dados.
4. **Data Store:** Os dados processados são carregados e persistidos de forma estruturada em um banco de dados relacional **PostgreSQL**, disponibilizando o histórico completo para futuras análises ou consumo por dashboards.

## 🛠️ Tecnologias Utilizadas
* **Linguagem:** Python 3
* **Mensageria:** Apache Kafka (v7.4.4) e Zookeeper (v7.4.4)
* **Banco de Dados:** PostgreSQL 15
* **Infraestrutura:** Docker e Docker Compose
* **Bibliotecas Principais:** `confluent-kafka`, `psycopg2-binary`

## 🚀 Como Executar o Projeto

### 1. Pré-requisitos
* Docker e Docker Desktop instalados e rodando.
* Python 3 instalado.

### 2. Subindo a Infraestrutura
Abra o terminal na raiz do projeto e execute o comando abaixo para iniciar o cluster Kafka e o banco PostgreSQL:
```bash
docker compose up -d
```

### 3. Instalando as Dependências
Instale as bibliotecas necessárias para o Python se comunicar com o Kafka e com o banco de dados:
```bash
pip install confluent-kafka psycopg2-binary
```

### 4. Executando o Pipeline
Para visualizar o fluxo completo, recomenda-se abrir dois terminais simultâneos.

No Terminal 1 (Inicie o Consumidor):
```bash
python consumer.py
```

No Terminal 2 (Inicie o Sensor Edge / Produtor):
```bash
python sensor_edge.py
```

### 5. Encerrando o Ambiente
Para parar a simulação, pressione Ctrl+C nos terminais rodando os scripts Python e, em seguida, desligue os contêineres com o comando abaixo:
```bash
docker compose down
```




