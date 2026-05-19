from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import yfinance as yf
import pandas as pd
import os
from sqlalchemy import create_engine

# --- ÉTAPE 1 : EXTRACTION (BRONZE) ---
def download_data():
    import yfinance as yf
    import pandas as pd
    import os
    
    tickers = ["AAPL", "GOOGL", "MSFT"]
    output_dir = "/opt/airflow/data/bronze"
    if not os.path.exists(output_dir): 
        os.makedirs(output_dir)
    
    for ticker in tickers:
        data = yf.download(ticker, period="1mo", interval="1d", progress=False)
        if data.empty:
            raise ValueError(f"L'API n'a rien renvoyé pour {ticker}.")
        data = data.reset_index()
        file_path = f"{output_dir}/{ticker}_raw.csv"
        data.to_csv(file_path, index=False)
        print(f"Extraction réussie pour {ticker}")

# --- ÉTAPE 2 : TRANSFORMATION (SILVER) ---
def clean_data():
    input_dir = "/opt/airflow/data/bronze"
    output_dir = "/opt/airflow/data/silver"
    if not os.path.exists(output_dir): 
        os.makedirs(output_dir)
    
    for filename in os.listdir(input_dir):
        if filename.endswith("_raw.csv"):
            df = pd.read_csv(os.path.join(input_dir, filename))
            if not df.empty:
                df.columns = [c.strip() for c in df.columns]
                df = df[['Date', 'Open', 'Close', 'Volume']]
                df.columns = ['date', 'prix_ouverture', 'prix_fermeture', 'volume']
                df['date_traitement'] = datetime.now().strftime("%Y-%m-%d %H:%M")
                
                # Extraire le nom de l'action (ex: AAPL)
                ticker = filename.split('_')[0]
                df['ticker'] = ticker
                
                new_name = filename.replace("_raw.csv", "_clean.csv")
                df.to_csv(os.path.join(output_dir, new_name), index=False)
                print(f"Nettoyage terminé pour {new_name}")

# --- ÉTAPE 3 : CHARGEMENT (GOLD) ---
def load_to_gold():
    input_dir = "/opt/airflow/data/silver"
    
    # Connexion à la base PostgreSQL
    engine = create_engine('postgresql+psycopg2://airflow:airflow@postgres/airflow')
    
    for filename in os.listdir(input_dir):
        if filename.endswith("_clean.csv"):
            df = pd.read_csv(os.path.join(input_dir, filename))
            
            # Injection dans la table 'stocks_gold'
            # if_exists='append' ajoute les lignes si la table existe déjà
            df.to_sql('stocks_gold', engine, if_exists='replace', index=False)
            print(f"Données de {filename} poussées dans PostgreSQL (Zone Gold).")

# --- CONFIGURATION DU DAG ---
default_args = {
    'owner': 'airflow',
    'start_date': datetime(2026, 1, 1),
}

with DAG(
    dag_id='mon_pipeline_complet',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False
) as dag:

    task_extraction = PythonOperator(
        task_id='extraire_donnees_bourse',
        python_callable=download_data
    )

    task_nettoyage = PythonOperator(
        task_id='nettoyer_donnees_silver',
        python_callable=clean_data
    )

    task_gold = PythonOperator(
        task_id='charger_donnees_gold',
        python_callable=load_to_gold
    )

    # Flux : Extraction -> Nettoyage -> Chargement Base de Données
    task_extraction >> task_nettoyage >> task_gold