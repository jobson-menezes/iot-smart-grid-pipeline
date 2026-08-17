import json
import psycopg2
from confluent_kafka import Consumer, KafkaError

# 1. Configurando a conexão com o Banco de Dados PostgreSQL
def conectar_banco():
    print("🗄️ Conectando ao PostgreSQL...")
    conn = psycopg2.connect(
        host="localhost",
        dbname="iot_smart_grid",
        user="admin",
        password="adminpassword",
        port=5432
    )
    # Criando a tabela caso ela ainda não exista
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS telemetria_sensores (
            id SERIAL PRIMARY KEY,
            device_id VARCHAR(50),
            voltagem NUMERIC(6,2),
            corrente NUMERIC(6,2),
            temperatura NUMERIC(6,2),
            status_alerta BOOLEAN,
            data_leitura TIMESTAMP
        );
    """)
    conn.commit()
    print("✅ Banco de dados conectado e tabela verificada!\n")
    return conn, cursor

# 2. Configurando o "Ouvinte" do Kafka
configuracao_consumidor = {
    'bootstrap.servers': '127.0.0.1:9092',
    'group.id': 'grupo_armazenamento_db', # Identificador do consumidor
    'auto.offset.reset': 'earliest'       # Lê desde a primeira mensagem disponível
}
consumidor = Consumer(configuracao_consumidor)

if __name__ == "__main__":
    # Inicia a conexão com o banco
    conn, cursor = conectar_banco()
    
    # Inscreve o consumidor no tópico correto
    topico = 'iot_telemetry'
    consumidor.subscribe([topico])
    
    print(f"🎧 Aguardando dados do sensor no tópico '{topico}'...")
    print("Pressione Ctrl+C para interromper.\n")

    try:
        while True:
            # Puxa mensagens do Kafka (espera até 1 segundo por vez)
            mensagem = consumidor.poll(1.0)

            if mensagem is None:
                continue
            if mensagem.error():
                print(f"❌ Erro no Kafka: {mensagem.error()}")
                continue

            # 3. Transformando e Salvando o Dado
            # A mensagem vem como "bytes", precisamos decodificar para texto e depois para JSON
            dados_brutos = mensagem.value().decode('utf-8')
            payload = json.loads(dados_brutos)

            # Extraindo os valores do JSON
            device_id = payload['device_id']
            voltagem = payload['leitura_voltagem_v']
            corrente = payload['leitura_corrente_a']
            temperatura = payload['temperatura_interna_c']
            alerta = payload['status_alerta']
            timestamp = payload['timestamp']

            # Inserindo no PostgreSQL
            inserir_query = """
                INSERT INTO telemetria_sensores 
                (device_id, voltagem, corrente, temperatura, status_alerta, data_leitura) 
                VALUES (%s, %s, %s, %s, %s, %s)
            """
            cursor.execute(inserir_query, (device_id, voltagem, corrente, temperatura, alerta, timestamp))
            conn.commit()

            # Imprimindo na tela para podermos visualizar o fluxo (A sua "Opção A")
            print(f"💾 [SALVO NO BANCO] {device_id} | Voltagem: {voltagem}V | Temp: {temperatura}°C | Alerta: {alerta}")

    except KeyboardInterrupt:
        print("\n🛑 Consumo encerrado pelo usuário.")
    
    finally:
        # Boas práticas: sempre fechar as conexões ao final
        consumidor.close()
        cursor.close()
        conn.close()
        print("🔌 Conexões encerradas com segurança.")