select *
from read_parquet('{{ env_var("LAKE") }}/export/*.parquet')
