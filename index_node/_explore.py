import dask.dataframe as dd

data_path = "/workspace/limengxun/Data/laion-5b/OpenDataLab___LAION-5B/raw/laion2b-en/part-00009-5114fd87-297e-42b0-9d11-50f1df323dfa-c000.snappy.parquet"

print("Reading data from:", data_path)
print("Columns in the dataset:", dd.read_parquet(data_path, nrows=0).columns.tolist())
df = dd.read_parquet(data_path, columns=["sample_id", 'url', 'text', 'license', 'pwatermark', 'nsfw', 'aesthetic_score'])
print(df.head())

for delayed_part in df.to_delayed():
    part_df = delayed_part.compute()
    for _, row in part_df.iterrows():
        print(row)
        break
    break
