from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values
import pandas as pd
from .logger import Logger


class SqlQueriesManager:
    def __init__(
        self,
        connection_id: str,
        data:pd.DataFrame
        ):
        self.connection_id=connection_id
        self.hook=PostgresHook(postgres_conn_id=connection_id)
        self.data=data
    
    def create_table_ifnot_exists(self)-> bool:
        query="""
        CREATE TABLE IF NOT EXISTS shipment_transactions(
        id BIGSERIAL PRIMARY KEY,
        transaction_id VARCHAR UNIQUE NOT NULL,
        is_enabled bool NOT NULL DEFAULT TRUE,
        resource_id VARCHAR NOT NULL,
        created_at TIMESTAMP NOT NULL DEFAULT NOW(),
        modified_at TIMESTAMP NOT NULL,
        operation_date TIMESTAMP NULL,
        amount float NULL,
        currency VARCHAR NULL
        );
        CREATE INDEX IF NOT EXISTS shipment_transactions_is_enabled_indx ON shipment_transactions USING btree(is_enabled);
        CREATE INDEX IF NOT EXISTS shipment_transactions_operation_date_indx ON shipment_transactions USING btree(operation_date);
        CREATE INDEX IF NOT EXISTS shipment_transactions_amount_indx ON shipment_transactions USING btree(amount);
        CREATE INDEX IF NOT EXISTS shipment_transactions_resource_id_indx ON shipment_transactions USING btree(resource_id);
        CREATE INDEX IF NOT EXISTS shipment_transactions_transaction_id_indx ON shipment_transactions USING btree(transaction_id);            
        )
        """
        try:
            self.hook.run(query)
            return True
        except Exception as e:
            Logger.error(f"Something goes wrong when executing the create table query:{e}")
            return False
    def upsert_data_lines(self)-> int:
        
        upsert_query="""
        INSERT INTO shipment_transactions (transaction_id,resource_id,amount,currency,operation_date)
        VALUES %s
        ON CONFLICT (shipment_transactions.transaction_id) 
        DO UPDATE SET 
                resource_id=EXCLUDED.resource_id,
                modified_at=NOW(),
                operation_date=EXCLUDED.operation_date,
                amount=EXCLUDED.amount,
                currency=EXCLUDED.currency,
                is_enabled=TRUE
        """
        values=[
            (
                r['transaction_id'],
                r['resource_id'],
                r['amount'],
                r['currency'],
                r['operation_date']
            )
            for _,r in self.data.iterrows
        ]
        try:
            conn = self.hook.get_conn()

            with conn.cursor() as c:
                execute_values(cur=c,sql=upsert_query,argslist=values)
                conn.commit()
                conn.close()
                return len(self.data)
        except ValueError as v:
            Logger.error(f"Error occurred during userting data:{v}")
            raise v(f"Error occurred during userting data:{v}")
        
    def data_metrics(self):
        metrics_query="""
        SELECT 
        count(CASE WHEN DATE(created_at)=DATE(now()) THEN 1 ELSE NULL END) AS new_tx,
        count(*) AS total_tx,
        SUM(amount) AS total_amount,
        AVG(amount) AS avg_amount
        FROM shipment_transactions;
        """
        try:
            results=self.hook.run(metrics_query)
            if results and results[0]:
                return {
                    "New Transactions":results[0][1] or 0,
                    "Total Transactions":results[0][0] or 0,
                    "Total Transactions Amount":results[0][2] or 0,
                    "Transactions Amount Average":results[0][3] or 0,
                }
        except Exception as e:
            Logger.error(f"Error occurred during metrics extraction:{e}")
            return {}