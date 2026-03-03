import dask.dataframe as dd
from collections import OrderedDict
from asyncio import Lock
import typing
from pathlib import Path

ColumnType = typing.Literal["sample_id", "url", "text", "license", "pwatermark", "nsfw", "aesthetic_score"]
DataType = typing.Dict[ColumnType, str]

class ParquetReader:
    def __init__(self, data_path: Path):
        self._df = None
        self._iter = None
        self._iter_index = 0
        self._lock = Lock()

        self.cache = OrderedDict()
        self.data_path = data_path
        self.columns = typing.get_args(ColumnType)
        self.cache_size = 100000
    
    @property
    def df(self) -> dd.DataFrame:
        if self._df is not None:
            return self._df
        print("Reading data from:", self.data_path)
        print("Columns in the dataset:", dd.read_parquet(self.data_path, nrows=0).columns.tolist())
        self._df = dd.read_parquet(self.data_path, columns=self.columns)
        return self._df
    
    def n_rows(self) -> int:
        return len(self.df)
    
    def iter_rows(self) -> typing.Generator[DataType, None, None]:
        for delayed_part in self.df.to_delayed():
            part_df = delayed_part.compute()
            for _, row in part_df.iterrows():
                data: DataType = {
                    "sample_id": row['sample_id'],
                    "url": row['url'],
                    "text": row['text'],
                    "license": row['license'],
                    "pwatermark": row['pwatermark'],
                    "nsfw": row['nsfw'],
                    "aesthetic_score": row['aesthetic_score']
                }
                for k, v in data.items():
                    data[k] = str(v)
                self._iter_index += 1
                yield data
    
    async def get_next(self, count: int = 1) -> list[DataType]:
        if self._iter is None:
            self._iter = self.iter_rows()
            self._iter_index = 0

        r = []
        for _ in range(count):
            try:
                record = self._iter.__next__()
                r.append(record)
            except StopIteration:
                break
        async with self._lock:
            for record in r:
                self.cache[record['sample_id']] = record
                while len(self.cache) > self.cache_size:
                    self.cache.popitem(last=False)      # Remove the oldest item
        return r
    
    async def progress(self, fraction: float) -> int:
        """
        Iterate through the dataset until we reach the record at the given timestamp (as a fraction of total rows).
        """
        if self._iter is None:
            self._iter = self.iter_rows()
            self._iter_index = 0
        
        total_rows = self.n_rows()
        if total_rows == 0:
            return 0
        
        pass_rows = 0
        while True:
            try:
                self._iter.__next__()
                pass_rows += 1
                if (float(pass_rows) / total_rows) >= fraction:
                    break
            except StopIteration:
                break
        return pass_rows
    
    async def get_record(self, sample_id: str) -> typing.Optional[DataType]:
        async with self._lock:
            if sample_id in self.cache:
                return self.cache[sample_id]
        return None
        
if __name__ == "__main__":
    
    from asyncio import run
    from tqdm import tqdm
    import psutil
    data_path = Path("/workspace/limengxun/Data/laion-5b/OpenDataLab___LAION-5B/raw/laion2b-en/part-00009-5114fd87-297e-42b0-9d11-50f1df323dfa-c000.snappy.parquet")
    reader = ParquetReader(data_path)
    bar = tqdm(total=reader.n_rows())
    process = psutil.Process()

    async def main():
        while True:
            N = 5
            records = await reader.get_next(N)
            bar.update(N)
            mem_usage = process.memory_info().rss / (1024 * 1024)
            bar.set_description(f"Memory usage: {mem_usage:.2f} MB")
            for record in records:
                assert record == await reader.get_record(record['sample_id'])
            if not records:
                break
    run(main())