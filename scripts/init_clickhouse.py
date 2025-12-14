import clickhouse_connect
import os
from dotenv import load_dotenv

load_dotenv()

def init_db():
    host = os.getenv('CLICKHOUSE_HOST', 'localhost')
    port = int(os.getenv('CLICKHOUSE_PORT', 8123))
    user = os.getenv('CLICKHOUSE_USER', 'default')
    password = os.getenv('CLICKHOUSE_PASSWORD', '')
    
    print(f"Connecting to ClickHouse at {host}:{port} as {user}")
    
    try:
        client = clickhouse_connect.get_client(
            host=host, 
            port=port,
            username=user,
            password=password
        )
        
        sql_path = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'sql', 'create_tables.sql'))
        with open(sql_path, 'r') as f:
            sql_script = f.read()
            
        statements = [s.strip() for s in sql_script.split(';') if s.strip()]
        for statement in statements:
            print(f"Executing: {statement[:50]}...")
            client.command(statement)
                
        print("Database initialized successfully.")
    except Exception as e:
        print(f"Failed to initialize database: {e}")

if __name__ == "__main__":
    init_db()
