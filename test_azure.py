import os
import time
from dotenv import load_dotenv
from azure.iot.device import IoTHubDeviceClient, Message

# 1. Cargar la clave desde el .env
load_dotenv()
conn_str = os.getenv("IOTHUB_DEVICE_CONNECTION_STRING")

def run_test():
    print("--- [TEST DE CONEXIÓN CLOUD] ---")
    try:
        # 2. Crear el cliente
        client = IoTHubDeviceClient.create_from_connection_string(conn_str)
        
        print("[1] Conectando a Azure...")
        client.connect()
        print("[OK] Conexión establecida.")

        # 3. Crear un mensaje de prueba
        payload = '{ "mensaje": "Hola Azure, Sunchales reportándose", "fase": "Día 8 - Test de Seguridad" }'
        msg = Message(payload)
        msg.content_encoding = "utf-8"
        msg.content_type = "application/json"

        print(f"[2] Enviando mensaje: {payload}")
        client.send_message(msg)
        print("[OK] Mensaje enviado con éxito.")

        # 4. Cerrar sesión
        client.disconnect()
        print("[3] Desconectado.")
        print("\n--- TEST FINALIZADO ---")

    except Exception as e:
        print(f"\n[ERROR CRÍTICO]: {e}")

if __name__ == "__main__":
    run_test()