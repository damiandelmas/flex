"""Where a test database's serving vectors are, for the statements flex/retrieve/store_sql.py writes.

The launcher works this out for itself (store_view_args); the tests compare its views with a Store made here."""
from flex.retrieve.store_sql import Store


class ServingTable:
    """Where a cell's serving vectors are, on a connection with the store attached."""

    def __init__(self, conn, table: str, schema: str = "serving", meta: str = "_meta"):
        self.conn, self.t, self.schema, self.meta = conn, table, schema, meta
        names = {r[0] for r in conn.execute(f"SELECT name FROM {schema}.sqlite_schema")}
        id_cols = {r[1] for r in conn.execute(f'PRAGMA {schema}.table_info("{table}_ids")')}
        main = {r[0] for r in conn.execute("SELECT name FROM main.sqlite_schema")}
        self.vectors = f'{schema}."{table}"'
        self.ids = f'{schema}."{table}_ids"'
        self.codes = (self.ids, f'{schema}."{table}_i8"') if {f"{table}_ids", f"{table}_i8"} <= names else None
        self.windows = f'{schema}."{table}_win"' if f"{table}_win" in names else None
        self.max_error = (f"(SELECT CAST(value AS REAL) FROM {schema}.{meta} WHERE key = '{table}:max_e')"
                          if self.codes else None)
        self.fresh = ((self.ids, f"SELECT CAST(value AS INTEGER) FROM {schema}.{meta} WHERE key = '{table}:generation'")
                      if "rid" in id_cols and "_vector_changes" in main else None)
        self.times = self.ids if "ts" in id_cols else None
        self.tables = main

    def store(self) -> Store:
        return Store(self.vectors, self.tables, codes=self.codes, windows=self.windows,
                     fresh=self.fresh, times=self.times, max_error=getattr(self, "max_error", None))


def inside_table(conn):
    """The serving table kept inside the database itself (flex serving build --inside)."""
    from flex.retrieve.serving_store import INSIDE_META, INSIDE_TABLE
    return ServingTable(conn, INSIDE_TABLE, "main", INSIDE_META)
