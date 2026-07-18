

import configparser
import psycopg2
from sql_queries import create_table_queries, drop_table_queries

def drop_tables(cur, conn):
    """
    Drops all tables in the database using the SQL queries defined 
    in the 'drop_table_queries' list.

    Parameters:
    - cur: Cursor object for executing database commands.
    - conn: Connection object to commit transactions.
    """
    for query in drop_table_queries:
        cur.execute(query)
        conn.commit()

def create_tables(cur, conn):
    """
    Creates all required tables in the database using the SQL queries 
    defined in the 'create_table_queries' list.

    Parameters:
    - cur: Cursor object for executing database commands.
    - conn: Connection object to commit transactions.
    """
    for query in create_table_queries:
        cur.execute(query)
        conn.commit()

def main():
    """
    The main entry point of the script. It:
    - Reads database configuration from 'dwh.cfg'.
    - Establishes a connection to the Redshift cluster.
    - Drops existing tables.
    - Creates new tables.
    - Closes the database connection.
    """
    config = configparser.ConfigParser()
    config.read('dwh.cfg')

    try:
        conn = psycopg2.connect(
            host=config.get("CLUSTER", "HOST").strip(),
            dbname=config.get("CLUSTER", "DWH_DB").strip(),
            user=config.get("CLUSTER", "DWH_DB_USER").strip(),
            password=config.get("CLUSTER", "DWH_DB_PASSWORD").strip(),
            port=config.get("CLUSTER", "DWH_PORT").strip()
        )
        cur = conn.cursor()
        print("Connected to Redshift successfully!")

        drop_tables(cur, conn)
        create_tables(cur, conn)

        conn.close()
        print("Tables created successfully!")
    
    except Exception as e:
        print("Error:", e)

if __name__ == "__main__":
    main()
