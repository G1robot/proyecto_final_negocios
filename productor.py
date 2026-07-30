import json
import time
import random
import datetime
import mysql.connector
from kafka import KafkaProducer

db_conexion = mysql.connector.connect(
    host="localhost",
    user="pc14",
    password="123456",
    database="dyjdb"
)
cursor = db_conexion.cursor()

productor = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("Sistema de Ventas (Productor) Iniciado...")
print("Registrando en BD y generando alertas en Kafka...\n")

try:
    contador = 1
    num_factura = 90000 
    
    while True:
        monto = random.choice([1500, 3200, 850, 62000, 450, 51000, 900])
        
        hoy = datetime.datetime.now()
        fecha_cliente = hoy.strftime('%Y-%m-%d')
        mes = hoy.strftime('%m')
        ano = hoy.year
        
        importe_neto = monto
        debito_fiscal = round(monto * 0.13, 3)
        
        sql = """
            INSERT INTO venta (
                idpuntoVenta, nitCliente, razonSocial, numFact, numAut, fechaCliente, 
                totalFact, importeIce, importeExento, importeNeto, debitoFiscal, 
                codigoControl, mes, ano, idrubro, tipo, estado, idresponsable, idcuenta, idrazonsocial
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """
        
        valores = (
            1,                      # idpuntoVenta
            3960558,                # nitCliente
            'KAFKA SIMULACION S.A.',# razonSocial
            num_factura,            # numFact
            5001001026524,          # numAut
            fecha_cliente,          # fechaCliente
            monto,                  # totalFact
            0.000,                  # importeIce
            0.000,                  # importeExento
            importe_neto,           # importeNeto
            debito_fiscal,          # debitoFiscal
            '0',                    # codigoControl
            mes,                    # mes
            ano,                    # ano
            0,                      # idrubro
            1,                      # tipo
            1,                      # estado
            1445,                   # idresponsable
            114,                    # idcuenta
            790948                       # idrazonsocial
        )
        
        cursor.execute(sql, valores)
        db_conexion.commit()
        id_generado = cursor.lastrowid
        
        transaccion = {
            "id_venta": id_generado,
            "razon_social": 'KAFKA SIMULACION S.A.',
            "monto": monto,
            "moneda": "Bs",
            "fecha": fecha_cliente
        }
        
        productor.send('alertas-bancarizacion', transaccion)
        print(f"Venta ID:{id_generado} (Factura {num_factura}) por {monto} Bs -> Guardada y enviada.")
        
        contador += 1
        num_factura += 1
        time.sleep(3)
        
except KeyboardInterrupt:
    print("\nSistema de ventas detenido.")
    cursor.close()
    db_conexion.close()