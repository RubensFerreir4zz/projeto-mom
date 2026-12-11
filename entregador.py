import json
import random
import sys
import time
from datetime import datetime

import pika

HOST = "localhost"
FILA = "pedidos_para_entrega"
credenciais = pika.PlainCredentials("admin", "admin")

nome = sys.argv[1] if len(sys.argv) > 1 else "Entregador"


def log(msg):
    print(f"[{datetime.now():%H:%M:%S}] [{nome.upper()}] {msg}", flush=True)


def processar(canal, metodo, propriedades, corpo):
    pedido = json.loads(corpo)

    if metodo.redelivered:
        log(f"REENTREGA: pedido {pedido['id']} voltou para a fila e foi reatribuído")

    log(f"Coletou {pedido['id']} em {pedido['restaurante']} -> {pedido['bairro_entrega']}")

    tempo = random.randint(3, 8)
    time.sleep(tempo)

    canal.basic_ack(delivery_tag=metodo.delivery_tag)
    log(f"Entregou {pedido['id']} em {tempo}s (ack enviado)")


def main():
    conexao = pika.BlockingConnection(
        pika.ConnectionParameters(host=HOST, credentials=credenciais)
    )
    canal = conexao.channel()

    canal.queue_declare(queue=FILA, durable=True)
    canal.basic_qos(prefetch_count=1)
    canal.basic_consume(queue=FILA, on_message_callback=processar, auto_ack=False)

    log("Disponível, aguardando pedidos... (Ctrl+C para sair)")
    try:
        canal.start_consuming()
    except KeyboardInterrupt:
        log("Interrompido! Pedidos sem ack voltam para a fila.")
        if conexao.is_open:
            conexao.close()


if __name__ == "__main__":
    main()
