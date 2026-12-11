import json
import random
import sys
from datetime import datetime

import pika

HOST = "localhost"
FILA = "pedidos_para_entrega"
credenciais = pika.PlainCredentials("admin", "admin")

RESTAURANTES = ["Pizzaria Bella", "Burger House", "Sushi Zen", "Cantina Nordestina"]
BAIRROS = ["Centro", "Tirol", "Ponta Negra", "Lagoa Nova", "Alecrim"]


def log(msg):
    print(f"[{datetime.now():%H:%M:%S}] [PRODUTOR] {msg}")


def criar_pedido(numero):
    return {
        "id": f"PED-{datetime.now():%H%M%S}-{numero:02d}",
        "restaurante": random.choice(RESTAURANTES),
        "bairro_entrega": random.choice(BAIRROS),
        "valor": round(random.uniform(20, 120), 2),
    }


def main():
    quantidade = int(sys.argv[1]) if len(sys.argv) > 1 else 1

    conexao = pika.BlockingConnection(
        pika.ConnectionParameters(host=HOST, credentials=credenciais)
    )
    canal = conexao.channel()

    canal.queue_declare(queue=FILA, durable=True)

    for i in range(1, quantidade + 1):
        pedido = criar_pedido(i)
        canal.basic_publish(
            exchange="",
            routing_key=FILA,
            body=json.dumps(pedido, ensure_ascii=False),
            properties=pika.BasicProperties(
                delivery_mode=pika.DeliveryMode.Persistent,
                content_type="application/json",
            ),
        )
        log(f"Pedido {pedido['id']} enviado -> {pedido['restaurante']} "
            f"para {pedido['bairro_entrega']} (R$ {pedido['valor']:.2f})")

    conexao.close()
    log(f"{quantidade} pedido(s) publicado(s) na fila '{FILA}'.")


if __name__ == "__main__":
    main()
