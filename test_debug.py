import firebase_admin
from firebase_admin import credentials, firestore
import os

# 1. Verificar si el archivo JSON existe en la carpeta actual
ruta = "firebase-key.json"
print(f"--- Verificando conexión a Firebase ---")
print(f"1. Buscando archivo '{ruta}' en: {os.getcwd()}")
print(f"¿El archivo existe físicamente? {os.path.exists(ruta)}")

try:
    # 2. Intentar inicializar Firebase
    cred = credentials.Certificate(ruta)
    firebase_admin.initialize_app(cred)
    db = firestore.client()
    print("2. Firebase inicializado correctamente.")

    # 3. Intentar escribir un documento
    print("3. Intentando escribir en Firestore...")
    db.collection("test_debug").add({"mensaje": "Conexión exitosa", "timestamp": "2026-05-28"})
    print("✅ ¡Escritura exitosa! El script tiene permisos para escribir.")

except Exception as e:
    print(f"❌ ERROR: {e}")

print("--- Fin del test ---")