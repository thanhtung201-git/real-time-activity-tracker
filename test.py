from dashboard.data_loader import load_table
from dashboard.config import TABLES
from dashboard.chart import chart_active_developers

df = load_table(TABLES["active_developers"])
fig = chart_active_developers(df)
fig.show()
