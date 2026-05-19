# 2. Lancer ce petit code
import yfinance as yf

# On télécharge les données de Google (GOOGL) sur les 5 derniers jours
data = yf.download("GOOGL", period="5d")

# On affiche les premières lignes
print(data.head())

# On affiche le type de données (très important pour Spark !)
print(data.info())