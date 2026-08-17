import json
import time
import random
from datetime import datetime
from confluent_kafka import Producer

# Configuração oficial e direta
configuracao = {
    'bootstrap.servers': '127.0.0.1:9092'
}
produtor = Producer(configuracao)

# Função para avisar se a entrega deu certo ou errado
def recibo_de_entrega(erro, mensagem):
    if erro is not None:
        print(f"❌ Erro ao enviar: {erro}")
    else:
        print(f"✅ [ENVIADO P/ KAFKA] Tópico: {mensagem.topic()} | Dados enviados com sucesso!")

def gerar_leitura_sensor(device_id):
    voltagem = round(random.uniform(215.0, 225.0), 2)
    corrente = round(random.uniform(10.0, 25.0), 2)
    temperatura = round(random.uniform(45.0, 85.0), 2)
    
    alerta = temperatura > 80.0
    
    payload = {
        "device_id": device_id,
        "leitura_voltagem_v": voltagem,
        "leitura_corrente_a": corrente,
        "temperatura_interna_c": temperatura,
        "status_alerta": alerta,
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    }
    return payload

if __name__ == "__main__":
    print("🔌 Iniciando simulação do sensor IoT Edge com Confluent Kafka...")
    print("Pressione Ctrl+C para interromper.\n")
    
    try:
        while True:
            dados = gerar_leitura_sensor("transformer_alpha_01")
            
            # Converte o dicionário em texto JSON e depois codifica
            dados_texto = json.dumps(dados).encode('utf-8')
            
            # Envia para o Kafka
            produtor.produce('iot_telemetry', value=dados_texto, callback=recibo_de_entrega)
            
            # Força o envio imediato e aciona o recibo
            produtor.poll(0)
            
            time.sleep(2)
            
    except KeyboardInterrupt:
        print("\n🛑 Simulação do sensor encerrada.")
        produtor.flush() # Garante que as últimas mensagens sejam entregues antes de fechar