import os
import psycopg2
import pandas as pd
from sqlalchemy import create_engine
from dotenv import load_dotenv
import datetime
import shutil
import logging



logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(message)s')
logger = logging.getLogger(__name__)

load_dotenv()

# Подключение 
conn = psycopg2.connect(
    dbname="postgres",
    user=os.getenv("DATABASE_USER"),
    password=os.getenv("DATABASE_PASSWORD"),
    host="localhost",
    port=5432,
    options="-c statement_timeout=300000"
)
cursor = conn.cursor()
cursor.execute("CREATE SCHEMA IF NOT EXISTS project")
cursor.execute("SET search_path TO project")
conn.commit()

engine = create_engine(
    f"postgresql://{os.getenv('DATABASE_USER')}:{os.getenv('DATABASE_PASSWORD')}@localhost:5432/postgres"
)

# Выполнение SQL-файла (чтенпие и создание таблиц)
try:
    with open('ddl_dml.sql', 'r', encoding='utf-8') as f:
        sql_project = f.read()

    commands = sql_project.split(';')
    for cmd in commands:
        if cmd.strip():
            try:
                cursor.execute(cmd)
                conn.commit()
            except psycopg2.errors.DuplicateTable:
                conn.rollback()

                continue
            except Exception as e:
                conn.rollback()
                logger.error(f"Ошибка при выполнении команды: {cmd[:50]}... - {e}")
                raise
except FileNotFoundError:
    logger.warning("Файл ddl_dml.sql не найден, пропускаем создание таблиц из SQL")

      # 1. СОЗДАНИЕ ТАБЛИЦ DWH
def create_dwh_tables():
    """Создание всех таблиц DWH"""
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS DWH_FACT_transactions (
            transaction_id varchar(128) PRIMARY KEY,
            transaction_date timestamp,
            amount numeric(15,2),
            card_num varchar(128),
            oper_type varchar(128),
            oper_result varchar(128),
            terminal varchar(128),
            create_dt timestamp,
            update_dt timestamp default '5999-12-31 23:59:59'
        )
    """)
    
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS DWH_FACT_passport_blacklist (
            entry_date DATE,
            passport_num VARCHAR(128),
            create_dt timestamp,
            update_dt timestamp default '5999-12-31 23:59:59',
            PRIMARY KEY (passport_num, entry_date)
        )
    """)
    
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS DWH_DIM_terminals (
            terminal_id varchar(128),
            terminal_type varchar(128),
            terminal_city varchar(128),
            terminal_address varchar(256),
            effective_from timestamp default '0001-01-01',
            effective_to timestamp default '5999-12-31 23:59:59',
            deleted_flg integer default 0,
            create_dt timestamp,
            update_dt timestamp default '5999-12-31 23:59:59'
        )
    """)
    
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_terminals_id ON DWH_DIM_terminals (terminal_id)")
    
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS REP_FRAUD (
            event_dt timestamp,
            passport varchar(128),
            fio varchar(256),
            phone varchar(128),
            event_type varchar(256),
            report_dt date default current_date
        )
    """)
    
    conn.commit()

#   2. СОЗДАНИЕ ПРЕДСТАВЛЕНИЙ
def create_views():
    """Создание всех представлений"""
    cursor.execute("DROP VIEW IF EXISTS V_DWH_DIM_terminals CASCADE")
    cursor.execute(""" 
        CREATE VIEW V_DWH_DIM_terminals AS 
            SELECT 
                terminal_id,
                terminal_type,
                terminal_city,
                terminal_address,
                deleted_flg,
                effective_from,
                effective_to
            FROM DWH_DIM_terminals
            WHERE deleted_flg = 0
              AND effective_to = '5999-12-31 23:59:59'::timestamp
    """)
    
    cursor.execute("DROP VIEW IF EXISTS V_DWH_passport_blacklist CASCADE")
    cursor.execute(""" 
        CREATE VIEW V_DWH_passport_blacklist AS 
            SELECT 
                entry_date,
                passport_num,
                create_dt,
                update_dt
            FROM DWH_FACT_passport_blacklist
    """)
    
    cursor.execute("DROP VIEW IF EXISTS V_DWH_FACT_transactions CASCADE")
    cursor.execute(""" 
        CREATE VIEW V_DWH_FACT_transactions AS 
            SELECT 
                transaction_id,
                transaction_date,
                amount,
                card_num,
                oper_type,
                oper_result,
                terminal,
                create_dt,
                update_dt
            FROM DWH_FACT_transactions
    """)
    
    conn.commit()
    
  # 3. ЗАГРУЗКА ДАННЫХ ИЗ ФАЙЛОВ В STG-СЛОЙ
def load_stg_terminals(file_path):
    """Загрузка данных терминалов в stg-слой"""
    df = pd.read_excel(file_path)
    df.columns = [c.lower() for c in df.columns]
    df.to_sql('stg_terminals', engine, schema='project', if_exists='replace', index=False)
    return len(df)

def load_stg_blacklist(file_path):
    """Загрузка данных черного списка в stg-слой"""
    df = pd.read_excel(file_path, names=['entry_date', 'passport_num'], header=0)
    df['entry_date'] = pd.to_datetime(df['entry_date'], format='%d.%m.%Y').dt.date
    df = df.drop_duplicates(subset=['entry_date', 'passport_num'])
    df.to_sql('stg_blacklist', engine, schema='project', if_exists='replace', index=False)
    return len(df)

def load_stg_transactions(file_path, file_date):
    """Загрузка данных транзакций в stg-слой"""
    df = pd.read_csv(file_path, sep=';', encoding='utf-8')
    if 'saction_id' in df.columns:
        df.rename(columns={'saction_id': 'transaction_id'}, inplace=True)
    df['transaction_date'] = pd.to_datetime(df['transaction_date'])
    df['amount'] = df['amount'].astype(str).str.replace(',', '.').astype(float)
    df['create_dt'] = pd.Timestamp(file_date)
    df.to_sql('stg_transactions', engine, schema='project', if_exists='replace', index=False)
    return len(df)

# 4. ЗАГРУЗКА ДАННЫХ ИЗ STG В DWH
def load_terminals_to_dwh():
    """Загрузка данных терминалов из stg в DWH (SCD2)"""
    current_datetime = datetime.datetime.now()
    current_date = current_datetime.date()
    
    cursor.execute("DROP TABLE IF EXISTS tmp_terminals_updates")
    cursor.execute("DROP TABLE IF EXISTS tmp_deleted_rows")
    
    cursor.execute(""" 
        CREATE TEMP TABLE tmp_terminals_updates AS 
            SELECT DISTINCT 
                t1.terminal_id,
                t1.terminal_type,
                t1.terminal_city,
                t1.terminal_address
            FROM stg_terminals t1
            LEFT JOIN V_DWH_DIM_terminals t2 
                ON t1.terminal_id = t2.terminal_id
                AND t1.terminal_type = t2.terminal_type
                AND t1.terminal_city = t2.terminal_city
                AND t1.terminal_address = t2.terminal_address
            WHERE t2.terminal_id IS NULL
    """)
    
    cursor.execute("""
        UPDATE DWH_DIM_terminals
        SET effective_to = %s - INTERVAL '1 day',
            update_dt = %s
        WHERE terminal_id IN (SELECT terminal_id FROM tmp_terminals_updates)
          AND effective_to = '5999-12-31 23:59:59'::timestamp
          AND deleted_flg = 0
    """, (current_date, current_datetime))
    
    cursor.execute(""" 
        INSERT INTO DWH_DIM_terminals (
            terminal_id,
            terminal_type,
            terminal_city,
            terminal_address,
            effective_from,
            create_dt,
            deleted_flg
        )
        SELECT 
            terminal_id,
            terminal_type,
            terminal_city,
            terminal_address,
            %s + (ROW_NUMBER() OVER (ORDER BY terminal_id) * interval '1 microsecond'),
            %s,
            0
        FROM tmp_terminals_updates
    """, (current_datetime, current_datetime))
    new_rows = cursor.rowcount
    
    cursor.execute(""" 
        CREATE TEMP TABLE tmp_deleted_rows AS 
            SELECT 
                t1.terminal_id
            FROM V_DWH_DIM_terminals t1 
            LEFT JOIN stg_terminals t2 
                ON t1.terminal_id = t2.terminal_id
            WHERE t2.terminal_id IS NULL      
    """)
    
    cursor.execute(""" 
        UPDATE DWH_DIM_terminals
        SET deleted_flg = 1,
            effective_to = %s - INTERVAL '1 day',
            update_dt = %s
        WHERE terminal_id IN (SELECT terminal_id FROM tmp_deleted_rows)
          AND effective_to = '5999-12-31 23:59:59'::timestamp
          AND deleted_flg = 0
    """, (current_date, current_datetime))
    deleted_rows = cursor.rowcount
    
    conn.commit()

def load_blacklist_to_dwh():
    """Загрузка данных черного списка из stg в DWH"""
    cursor.execute("DROP TABLE IF EXISTS tmp_passport_blacklist_new_rows")
    
    cursor.execute(""" 
        CREATE TEMP TABLE tmp_passport_blacklist_new_rows AS 
            SELECT 
                t1.entry_date,
                t1.passport_num,
                CURRENT_TIMESTAMP as create_dt
            FROM stg_blacklist t1
            LEFT JOIN V_DWH_passport_blacklist t2 
                ON t1.passport_num = t2.passport_num
                AND t1.entry_date = t2.entry_date
            WHERE t2.passport_num IS NULL      
    """)
    
    cursor.execute(""" 
        INSERT INTO DWH_FACT_passport_blacklist (
            entry_date,
            passport_num,
            create_dt
        )
        SELECT
            entry_date,
            passport_num,
            create_dt
        FROM tmp_passport_blacklist_new_rows
        ON CONFLICT (passport_num, entry_date) DO NOTHING
    """)
    new_rows = cursor.rowcount
    
    conn.commit()

def load_transactions_to_dwh():
    """Загрузка данных транзакций из stg в DWH"""
    cursor.execute("DROP TABLE IF EXISTS tmp_FACT_transactions_new_rows")
    
    # ### Приводим transaction_id к одному типу (varchar)
    cursor.execute(""" 
        CREATE TEMP TABLE tmp_FACT_transactions_new_rows AS 
            SELECT 
                t1.transaction_id::varchar(128) as transaction_id, 
                t1.transaction_date, 
                t1.amount, 
                t1.card_num, 
                t1.oper_type, 
                t1.oper_result, 
                t1.terminal, 
                t1.create_dt
            FROM stg_transactions t1
            LEFT JOIN V_DWH_FACT_transactions t2 
                ON t1.transaction_id::varchar(128) = t2.transaction_id
            WHERE t2.transaction_id IS NULL      
    """)
    
    cursor.execute(""" 
        INSERT INTO DWH_FACT_transactions(
            transaction_id, 
            transaction_date, 
            amount, 
            card_num, 
            oper_type, 
            oper_result, 
            terminal, 
            create_dt     
        )
        SELECT
            transaction_id, 
            transaction_date, 
            amount, 
            card_num, 
            oper_type, 
            oper_result, 
            terminal, 
            create_dt
        FROM tmp_FACT_transactions_new_rows 
        ON CONFLICT (transaction_id) DO NOTHING
    """)
    new_rows = cursor.rowcount
    
    conn.commit()


     # 5. ПоИСК МОШЕННИЧЕСКИХ ОПЕРАЦИЙ
def find_fraud(file_date):
    """Поиск мошеннических операций за указанную дату"""
    report_date = datetime.datetime.now().date()
    total_fraud = 0
    
    # 1. Просроченный паспорт
    cursor.execute("""
        INSERT INTO REP_FRAUD (event_dt, passport, fio, phone, event_type, report_dt)
        SELECT DISTINCT 
               DATE(t.transaction_date) as event_dt,
               c.passport_num,
               CONCAT(c.last_name, ' ', c.first_name, ' ', COALESCE(c.patronymic, '')),
               c.phone,
               'Совершение операции при просроченном паспорте',
               %s
        FROM DWH_FACT_transactions t
        JOIN cards ca ON t.card_num = ca.card_num
        JOIN accounts a ON ca.account = a.account
        JOIN clients c ON a.client = c.client_id
        WHERE date(t.transaction_date) = %s
          AND c.passport_valid_to < %s
    """, (report_date, file_date, file_date))
    total_fraud += cursor.rowcount
    
    # 2. Черный список
    cursor.execute("""
        INSERT INTO REP_FRAUD (event_dt, passport, fio, phone, event_type, report_dt)
        SELECT DISTINCT 
               DATE(t.transaction_date) as event_dt,
               c.passport_num,
               CONCAT(c.last_name, ' ', c.first_name, ' ', COALESCE(c.patronymic, '')),
               c.phone,
               'Паспорт в черном списке',
               %s
        FROM DWH_FACT_transactions t
        JOIN cards ca ON t.card_num = ca.card_num
        JOIN accounts a ON ca.account = a.account
        JOIN clients c ON a.client = c.client_id
        JOIN DWH_FACT_passport_blacklist bl ON c.passport_num = bl.passport_num
        WHERE date(t.transaction_date) = %s
    """, (report_date, file_date))
    total_fraud += cursor.rowcount
    
    # 3. Недействующий договор
    cursor.execute("""
        INSERT INTO REP_FRAUD (event_dt, passport, fio, phone, event_type, report_dt)
        SELECT DISTINCT 
               DATE(t.transaction_date) as event_dt,
               c.passport_num,
               CONCAT(c.last_name, ' ', c.first_name, ' ', COALESCE(c.patronymic, '')),
               c.phone,
               'Недействующий договор',
               %s
        FROM DWH_FACT_transactions t
        JOIN cards ca ON t.card_num = ca.card_num
        JOIN accounts a ON ca.account = a.account
        JOIN clients c ON a.client = c.client_id
        WHERE date(t.transaction_date) = %s
          AND a.valid_to < %s
    """, (report_date, file_date, file_date))
    total_fraud += cursor.rowcount
    
    # 4. Разные города за час
    cursor.execute("""
        INSERT INTO REP_FRAUD (event_dt, passport, fio, phone, event_type, report_dt)
        SELECT DISTINCT 
               t2.transaction_date,
               c.passport_num,
               CONCAT(c.last_name, ' ', c.first_name, ' ', COALESCE(c.patronymic, '')),
               c.phone,
               'Операции в разных городах за час',
               %s
        FROM DWH_FACT_transactions t1
        JOIN DWH_FACT_transactions t2 ON t1.card_num = t2.card_num 
            AND t1.transaction_date < t2.transaction_date
            AND t2.transaction_date - t1.transaction_date <= interval '1 hour'
        JOIN cards ca ON t2.card_num = ca.card_num
        JOIN accounts a ON ca.account = a.account
        JOIN clients c ON a.client = c.client_id
        LEFT JOIN V_DWH_DIM_terminals term1 ON t1.terminal = term1.terminal_id
        LEFT JOIN V_DWH_DIM_terminals term2 ON t2.terminal = term2.terminal_id
        WHERE date(t2.transaction_date) = %s
          AND term1.terminal_city != term2.terminal_city
    """, (report_date, file_date))
    total_fraud += cursor.rowcount

 # 5. Попытка подбора суммы   
    cursor.execute("""
    WITH transaction_sequence AS (
        SELECT 
            t.transaction_id,
            t.transaction_date,
            t.amount,
            t.card_num,
            t.oper_result,
            ca.account,
            -- Количество отклоненных операций за последние 20 минут
            SUM(CASE WHEN t.oper_result != 'SUCCESS' THEN 1 ELSE 0 END) 
                OVER (PARTITION BY t.card_num 
                      ORDER BY t.transaction_date 
                      RANGE BETWEEN INTERVAL '20 minutes' PRECEDING AND CURRENT ROW) as declined_cnt,
            -- Проверка что сумма меньше предыдущей
            t.amount < LAG(t.amount) OVER (PARTITION BY t.card_num ORDER BY t.transaction_date) as is_less_than_prev
        FROM DWH_FACT_transactions t
        JOIN cards ca ON t.card_num = ca.card_num
        WHERE date(t.transaction_date) = %s
    )
    INSERT INTO REP_FRAUD (event_dt, passport, fio, phone, event_type, report_dt)
    SELECT DISTINCT
        ts.transaction_date,
        c.passport_num,
        CONCAT(c.last_name, ' ', c.first_name, ' ', COALESCE(c.patronymic, '')),
        c.phone,
        'Попытка подбора суммы',
        %s
    FROM transaction_sequence ts
    JOIN cards ca ON ts.card_num = ca.card_num
    JOIN accounts a ON ca.account = a.account
    JOIN clients c ON a.client = c.client_id
    WHERE ts.oper_result = 'SUCCESS'  -- Успешная операция
        AND ts.declined_cnt >= 3  -- Было минимум 3 отклоненных за 20 минут
        AND ts.is_less_than_prev = TRUE  -- Сумма меньше предыдущей
        AND EXISTS (  -- Проверяем что все предыдущие суммы убывали
            SELECT 1
            FROM transaction_sequence ts2
            WHERE ts2.card_num = ts.card_num
                AND ts2.transaction_date < ts.transaction_date
                AND ts2.transaction_date >= ts.transaction_date - INTERVAL '20 minutes'
            HAVING BOOL_AND(ts2.is_less_than_prev) = TRUE
        )
""", (file_date, report_date))
    
    total_fraud += cursor.rowcount
    
    conn.commit()
    return total_fraud


   # 6. ОСНОВНАЯ ПРОГРАММА  запуск  
def main():
    if not os.path.exists("archive"):
        os.makedirs("archive")
    
    create_dwh_tables()
    create_views()
    
    dates = ['01032021', '02032021', '03032021']
    
    for date_str in dates:
        file_date = datetime.datetime.strptime(date_str, '%d%m%Y').date()
        
        # Терминалы
        term_file = f"data/terminals_{date_str}.xlsx"
        if os.path.exists(term_file):
            logger.info(f"Обработка терминалов за {date_str}")
            load_stg_terminals(term_file)
            load_terminals_to_dwh()
            shutil.move(term_file, f"archive/terminals_{date_str}.xlsx.backup")
        
        # Черный список
        bl_file = f"data/passport_blacklist_{date_str}.xlsx"
        if os.path.exists(bl_file):
            logger.info(f"Обработка черного списка за {date_str}")
            load_stg_blacklist(bl_file)
            load_blacklist_to_dwh()
            shutil.move(bl_file, f"archive/passport_blacklist_{date_str}.xlsx.backup")
        
        # Транзакции
        trans_file = f"data/transactions_{date_str}.txt"
        if os.path.exists(trans_file):
            logger.info(f"Обработка транзакций за {date_str}")
            load_stg_transactions(trans_file, file_date)
            load_transactions_to_dwh()
            shutil.move(trans_file, f"archive/transactions_{date_str}.txt.backup")
            fraud_count = find_fraud(file_date)
            logger.info(f"Найдено мошеннических операций: {fraud_count}")
    
    cursor.close()
    conn.close()
    logger.info("Обработка завершена")

if __name__ == "__main__":
    main()