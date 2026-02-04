
import pyodbc
import pandas as pd
import numpy as np
from datetime import datetime
import os

class ETLPipeline:

    
    def __init__(self, server, database, username=None, password=None):

        self.server = self.server = 'localhost\\SQLEXPRESS02' 
        self.database = 'ETL'
        self.username = None
        self.password = None
        self.conn = None
        
    def connect(self):
        """
        Establece la conexión con la base de datos
        """
        try:
            if self.username and self.password:
                # Autenticación SQL Server
                conn_string = f'DRIVER={{ODBC Driver 17 for SQL Server}};SERVER={self.server};DATABASE={self.database};UID={self.username};PWD={self.password}'
            else:
                # Autenticación Windows
                conn_string = f'DRIVER={{ODBC Driver 17 for SQL Server}};SERVER={self.server};DATABASE={self.database};Trusted_Connection=yes;'
            
            self.conn = pyodbc.connect(conn_string)
            print(f"✓ Conexión exitosa a la base de datos '{self.database}'")
            return True
        except Exception as e:
            print(f"✗ Error al conectar a la base de datos: {e}")
            return False
    
    def disconnect(self):
        """
        Cierra la conexión con la base de datos
        """
        if self.conn:
            self.conn.close()
            print("✓ Conexión cerrada")
    
    # ==================== EXTRACCIÓN ====================
    
    def extract_csv(self, filepath, encoding='utf-8'):
        """
        Extrae datos desde un archivo CSV
        
        Args:
            filepath: Ruta al archivo CSV
            encoding: Codificación del archivo
            
        Returns:
            DataFrame de pandas con los datos
        """
        try:
            df = pd.read_csv(filepath, encoding=encoding)
            print(f"✓ Extraídos {len(df)} registros desde {os.path.basename(filepath)}")
            return df
        except Exception as e:
            print(f"✗ Error al leer CSV {filepath}: {e}")
            return None
    
    # ==================== TRANSFORMACIÓN ====================
    
    def clean_customers(self, df):
        """
        Limpia y transforma los datos de clientes
        
        Args:
            df: DataFrame con datos de clientes
            
        Returns:
            DataFrame limpio
        """
        print("\n--- Limpiando datos de CUSTOMERS ---")
        
        # Hacer una copia para no modificar el original
        df_clean = df.copy()
        
        # Renombrar columnas si es necesario para coincidir con la BD
        column_mapping = {
            'CustomerID': 'customer_id',
            'FirstName': 'firstName',
            'LastName': 'lastName',
            'Email': 'email',
            'Phone': 'phone',
            'City': 'city',
            'Country': 'country'
        }
        df_clean = df_clean.rename(columns=column_mapping)
        
        # Registros iniciales
        initial_count = len(df_clean)
        
        # Eliminar duplicados basados en customer_id
        df_clean = df_clean.drop_duplicates(subset=['customer_id'], keep='first')
        duplicates_removed = initial_count - len(df_clean)
        
        # Eliminar filas donde customer_id sea nulo
        df_clean = df_clean.dropna(subset=['customer_id'])
        
        # Limpiar espacios en blanco
        string_columns = ['firstName', 'lastName', 'email', 'phone', 'city', 'country']
        for col in string_columns:
            if col in df_clean.columns:
                df_clean[col] = df_clean[col].astype(str).str.strip()
                df_clean[col] = df_clean[col].replace('nan', np.nan)
        
        # Validar formato de email (básico)
        if 'email' in df_clean.columns:
            df_clean['email'] = df_clean['email'].apply(
                lambda x: x if '@' in str(x) else np.nan
            )
        
        # Convertir customer_id a entero
        df_clean['customer_id'] = df_clean['customer_id'].astype(int)
        
        print(f"  - Registros iniciales: {initial_count}")
        print(f"  - Duplicados eliminados: {duplicates_removed}")
        print(f"  - Registros finales: {len(df_clean)}")
        
        return df_clean
    
    def clean_products(self, df):
        """
        Limpia y transforma los datos de productos
        
        Args:
            df: DataFrame con datos de productos
            
        Returns:
            DataFrame limpio
        """
        print("\n--- Limpiando datos de PRODUCTS ---")
        
        df_clean = df.copy()
        
        # Renombrar columnas
        column_mapping = {
            'ProductID': 'product_id',
            'ProductName': 'product_name',
            'Category': 'category',
            'Price': 'price',
            'Stock': 'stock'
        }
        df_clean = df_clean.rename(columns=column_mapping)
        
        initial_count = len(df_clean)
        
        # Eliminar duplicados
        df_clean = df_clean.drop_duplicates(subset=['product_id'], keep='first')
        duplicates_removed = initial_count - len(df_clean)
        
        # Eliminar nulos en campos clave
        df_clean = df_clean.dropna(subset=['product_id', 'product_name'])
        
        # Limpiar strings
        string_columns = ['product_name', 'category']
        for col in string_columns:
            if col in df_clean.columns:
                df_clean[col] = df_clean[col].astype(str).str.strip()
        
        # Validar y limpiar precios y stock
        df_clean['price'] = pd.to_numeric(df_clean['price'], errors='coerce')
        df_clean['stock'] = pd.to_numeric(df_clean['stock'], errors='coerce')
        
        # Eliminar productos con precio o stock inválidos
        df_clean = df_clean.dropna(subset=['price', 'stock'])
        
        # Asegurar que precio y stock sean positivos
        df_clean = df_clean[(df_clean['price'] > 0) & (df_clean['stock'] >= 0)]
        
        # Convertir tipos
        df_clean['product_id'] = df_clean['product_id'].astype(int)
        df_clean['stock'] = df_clean['stock'].astype(int)
        
        print(f"  - Registros iniciales: {initial_count}")
        print(f"  - Duplicados eliminados: {duplicates_removed}")
        print(f"  - Registros finales: {len(df_clean)}")
        
        return df_clean
    
    def clean_orders(self, df):
        """
        Limpia y transforma los datos de órdenes
        
        Args:
            df: DataFrame con datos de órdenes
            
        Returns:
            DataFrame limpio
        """
        print("\n--- Limpiando datos de ORDERS ---")
        
        df_clean = df.copy()
        
        # Renombrar columnas
        column_mapping = {
            'OrderID': 'order_id',
            'CustomerID': 'customer_id',
            'OrderDate': 'orderDate',
            'Status': 'statuss'
        }
        df_clean = df_clean.rename(columns=column_mapping)
        
        initial_count = len(df_clean)
        
        # Eliminar duplicados
        df_clean = df_clean.drop_duplicates(subset=['order_id'], keep='first')
        duplicates_removed = initial_count - len(df_clean)
        
        # Eliminar nulos en campos clave
        df_clean = df_clean.dropna(subset=['order_id', 'customer_id'])
        
        # Normalizar fechas
        df_clean['orderDate'] = pd.to_datetime(df_clean['orderDate'], errors='coerce')
        df_clean = df_clean.dropna(subset=['orderDate'])
        
        # Limpiar status
        if 'statuss' in df_clean.columns:
            df_clean['statuss'] = df_clean['statuss'].astype(str).str.strip()
        
        # Convertir tipos
        df_clean['order_id'] = df_clean['order_id'].astype(int)
        df_clean['customer_id'] = df_clean['customer_id'].astype(int)
        
        print(f"  - Registros iniciales: {initial_count}")
        print(f"  - Duplicados eliminados: {duplicates_removed}")
        print(f"  - Registros finales: {len(df_clean)}")
        
        return df_clean
    
    def clean_order_details(self, df):
        """
        Limpia y transforma los datos de detalles de órdenes
        Calcula el campo derivado TotalPrice = Quantity × Price
        
        Args:
            df: DataFrame con datos de detalles de órdenes
            
        Returns:
            DataFrame limpio
        """
        print("\n--- Limpiando datos de ORDER_DETAILS ---")
        
        df_clean = df.copy()
        
        # Renombrar columnas
        column_mapping = {
            'OrderID': 'order_id',
            'ProductID': 'product_id',
            'Quantity': 'quantity',
            'TotalPrice': 'totalPrice'
        }
        df_clean = df_clean.rename(columns=column_mapping)
        
        initial_count = len(df_clean)
        
        # Eliminar nulos en campos clave
        df_clean = df_clean.dropna(subset=['order_id', 'product_id', 'quantity'])
        
        # Validar cantidad
        df_clean['quantity'] = pd.to_numeric(df_clean['quantity'], errors='coerce')
        df_clean = df_clean.dropna(subset=['quantity'])
        df_clean = df_clean[df_clean['quantity'] > 0]
        
        # Validar totalPrice si existe
        if 'totalPrice' in df_clean.columns:
            df_clean['totalPrice'] = pd.to_numeric(df_clean['totalPrice'], errors='coerce')
        
        # Convertir tipos
        df_clean['order_id'] = df_clean['order_id'].astype(int)
        df_clean['product_id'] = df_clean['product_id'].astype(int)
        df_clean['quantity'] = df_clean['quantity'].astype(int)
        
        print(f"  - Registros iniciales: {initial_count}")
        print(f"  - Registros finales: {len(df_clean)}")
        
        return df_clean
    
    def validate_referential_integrity(self, df_customers, df_products, df_orders, df_order_details):
        """
        Valida la integridad referencial entre las tablas
        
        Args:
            df_customers: DataFrame de clientes
            df_products: DataFrame de productos
            df_orders: DataFrame de órdenes
            df_order_details: DataFrame de detalles de órdenes
            
        Returns:
            Tupla con DataFrames validados
        """
        print("\n--- Validando integridad referencial ---")
        
        # Validar que las órdenes tengan clientes existentes
        valid_customer_ids = set(df_customers['customer_id'])
        initial_orders = len(df_orders)
        df_orders = df_orders[df_orders['customer_id'].isin(valid_customer_ids)]
        orders_removed = initial_orders - len(df_orders)
        print(f"  - Órdenes con customer_id inválido eliminadas: {orders_removed}")
        
        # Validar que los detalles tengan órdenes existentes
        valid_order_ids = set(df_orders['order_id'])
        initial_details = len(df_order_details)
        df_order_details = df_order_details[df_order_details['order_id'].isin(valid_order_ids)]
        details_removed = initial_details - len(df_order_details)
        print(f"  - Detalles con order_id inválido eliminados: {details_removed}")
        
        # Validar que los detalles tengan productos existentes
        valid_product_ids = set(df_products['product_id'])
        initial_details = len(df_order_details)
        df_order_details = df_order_details[df_order_details['product_id'].isin(valid_product_ids)]
        details_removed = initial_details - len(df_order_details)
        print(f"  - Detalles con product_id inválido eliminados: {details_removed}")
        
        return df_customers, df_products, df_orders, df_order_details
    
    # ==================== CARGA ====================
    
    def load_data(self, df, table_name):
        """
        Carga datos en una tabla de la base de datos
        
        Args:
            df: DataFrame con los datos a cargar
            table_name: Nombre de la tabla destino
            
        Returns:
            Número de registros insertados
        """
        if df is None or len(df) == 0:
            print(f"✗ No hay datos para cargar en {table_name}")
            return 0
        
        try:
            cursor = self.conn.cursor()
            
            # Obtener columnas del DataFrame
            columns = list(df.columns)
            
            # Para order_details, excluir order_detail_id ya que es IDENTITY
            if table_name == 'order_details':
                columns = [col for col in columns if col != 'order_detail_id']
                df_to_insert = df[columns]
            else:
                df_to_insert = df
            
            # Crear la query de INSERT
            placeholders = ','.join(['?' for _ in columns])
            column_names = ','.join(columns)
            insert_query = f"INSERT INTO {table_name} ({column_names}) VALUES ({placeholders})"
            
            # Insertar los datos
            records_inserted = 0
            for index, row in df_to_insert.iterrows():
                try:
                    values = tuple(row[col] for col in columns)
                    cursor.execute(insert_query, values)
                    records_inserted += 1
                except Exception as e:
                    print(f"  ✗ Error insertando fila {index}: {e}")
            
            self.conn.commit()
            print(f"✓ {records_inserted} registros insertados en {table_name}")
            
            cursor.close()
            return records_inserted
            
        except Exception as e:
            print(f"✗ Error al cargar datos en {table_name}: {e}")
            self.conn.rollback()
            return 0
    
    def get_table_count(self, table_name):
        """
        Obtiene el número de registros en una tabla
        
        Args:
            table_name: Nombre de la tabla
            
        Returns:
            Número de registros
        """
        try:
            cursor = self.conn.cursor()
            cursor.execute(f"SELECT COUNT(*) FROM {table_name}")
            count = cursor.fetchone()[0]
            cursor.close()
            return count
        except Exception as e:
            print(f"Error al contar registros en {table_name}: {e}")
            return 0
    
    def show_table_sample(self, table_name, limit=5):
        """
        Muestra una muestra de registros de una tabla
        
        Args:
            table_name: Nombre de la tabla
            limit: Número de registros a mostrar
        """
        try:
            query = f"SELECT TOP {limit} * FROM {table_name}"
            df = pd.read_sql(query, self.conn)
            print(f"\n--- Muestra de {table_name} ---")
            print(df.to_string())
        except Exception as e:
            print(f"Error al obtener muestra de {table_name}: {e}")


def main():
    """
    Función principal que ejecuta el pipeline ETL completo
    """
    print("="*60)
    print("SISTEMA DE ANÁLISIS DE VENTAS - PIPELINE ETL")
    print("="*60)
    
    # ==================== CONFIGURACIÓN ====================
    # Ajusta estos parámetros según tu configuración
    SERVER = 'localhost'  # o 'localhost\\SQLEXPRESS' o tu servidor
    DATABASE = 'ETL'
    USERNAME = None  # Usar None para autenticación Windows
    PASSWORD = None
    
    # Rutas a los archivos CSV (ajustar según tu ubicación)
    CUSTOMERS_CSV = 'customers.csv'
    PRODUCTS_CSV = 'products.csv'
    ORDERS_CSV = 'orders.csv'
    ORDER_DETAILS_CSV = 'order_details.csv'
    
    # ==================== INICIALIZACIÓN ====================
    etl = ETLPipeline(SERVER, DATABASE, USERNAME, PASSWORD)
    
    if not etl.connect():
        print("No se pudo conectar a la base de datos. Abortando...")
        return
    
    try:
        # ==================== EXTRACCIÓN ====================
        print("\n" + "="*60)
        print("FASE 1: EXTRACCIÓN DE DATOS")
        print("="*60)
        
        df_customers = etl.extract_csv(CUSTOMERS_CSV)
        df_products = etl.extract_csv(PRODUCTS_CSV)
        df_orders = etl.extract_csv(ORDERS_CSV)
        df_order_details = etl.extract_csv(ORDER_DETAILS_CSV)
        
        # ==================== TRANSFORMACIÓN ====================
        print("\n" + "="*60)
        print("FASE 2: TRANSFORMACIÓN Y LIMPIEZA DE DATOS")
        print("="*60)
        
        df_customers_clean = etl.clean_customers(df_customers)
        df_products_clean = etl.clean_products(df_products)
        df_orders_clean = etl.clean_orders(df_orders)
        df_order_details_clean = etl.clean_order_details(df_order_details)
        
        # Validar integridad referencial
        df_customers_clean, df_products_clean, df_orders_clean, df_order_details_clean = \
            etl.validate_referential_integrity(
                df_customers_clean, 
                df_products_clean, 
                df_orders_clean, 
                df_order_details_clean
            )
        
        # ==================== CARGA ====================
        print("\n" + "="*60)
        print("FASE 3: CARGA DE DATOS EN LA BASE DE DATOS")
        print("="*60)
        
        # Cargar en orden respetando las FK
        etl.load_data(df_customers_clean, 'customers')
        etl.load_data(df_products_clean, 'products')
        etl.load_data(df_orders_clean, 'orders')
        etl.load_data(df_order_details_clean, 'order_details')
        
        # ==================== VERIFICACIÓN ====================
        print("\n" + "="*60)
        print("FASE 4: VERIFICACIÓN DE RESULTADOS")
        print("="*60)
        
        print("\nCantidad de registros por tabla:")
        print(f"  - customers: {etl.get_table_count('customers')}")
        print(f"  - products: {etl.get_table_count('products')}")
        print(f"  - orders: {etl.get_table_count('orders')}")
        print(f"  - order_details: {etl.get_table_count('order_details')}")
        
        # Mostrar muestras
        etl.show_table_sample('customers', 3)
        etl.show_table_sample('products', 3)
        etl.show_table_sample('orders', 3)
        etl.show_table_sample('order_details', 3)
        
        print("\n" + "="*60)
        print("✓ PIPELINE ETL COMPLETADO EXITOSAMENTE")
        print("="*60)
        
    except Exception as e:
        print(f"\n✗ Error durante la ejecución del pipeline: {e}")
    
    finally:
        etl.disconnect()


if __name__ == "__main__":
    main()
