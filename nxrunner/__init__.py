

class NWebDB:
    """
      Mixin fuer Runner, die eigene Tabellen in der nweb-Persistence (Arg DB) anlegen.

      Die Tabellen stehen in DB_TABLES, get_db_table_names() liefert sie (z.B. fuer DbBrowser oder Backups).
    """

    DB_TABLES = ()

    def get_db_table_names(self) -> list:
        """ Namen der eigenen Tabellen dieses Runners in der nweb-Persistence """
        return list(self.DB_TABLES)
