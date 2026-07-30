import json
from kafka import KafkaConsumer

consumidor = KafkaConsumer(
    'alertas-bancarizacion',
    bootstrap_servers=['localhost:9092'],
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='latest'
)

print("Auditor de Bancarización Iniciado.")
print("Escuchando transacciones en tiempo real...\n")

for mensaje in consumidor:
    datos = mensaje.value
    monto = datos['monto']
    
    if monto >= 50000:
        print("==================================================")
        print(f"¡ALERTA DE BANCARIZACIÓN DETECTADA EN VIVO!")
        print(f"ID Venta: {datos['id_venta']} | Monto: {monto} Bs")
        print("Esta transacción requiere respaldo bancario inmediato.")
        print("==================================================\n")
    else:
        print(f"Transacción #{datos['id_venta']} normal ({monto} Bs). Sin acción requerida.")