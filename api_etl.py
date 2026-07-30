from flask import Flask, jsonify
import subprocess

app = Flask(__name__)

@app.route('/ejecutar-etl', methods=['GET'])
def ejecutar_etl():
    print("Recibiendo orden de n8n. Iniciando PySpark...")
    try:
        comando = [r"E:\Python\Python310\python.exe", r"E:\U\Inteligencia_de_negocios\scripts\pyspark\proyecto_final\etl_contable.py"]
        subprocess.run(comando, check=True)
        
        return jsonify({"estado": "Exito", "mensaje": "ETL de PySpark finalizado correctamente."}), 200
    except subprocess.CalledProcessError as e:
        return jsonify({"estado": "Error", "mensaje": str(e)}), 500

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000)