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
        
        with open('sql/create_tables.sql', 'r') as f:
            sql_script = f.read()
            
        statements = sql_script.split(';')
        for statement in statements:
            if statement.strip():
                print(f"Executing: {statement[:50].strip()}...")
                client.command(statement)
                
        print("Database initialized successfully.")
    except Exception as e:
        print(f"Failed to initialize database: {e}")

if __name__ == "__main__":
    init_db()
