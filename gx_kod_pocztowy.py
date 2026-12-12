"""
Prosty przyklad Great Expectations (GX Core 1.x):
walidacja kolumny KOD_POCZTOWY w tabeli SGH.PUBLIC.BAZA_KLIENTOW_WWW.

Instalacja:
    pip install "great_expectations>=1.0" snowflake-connector-python pandas

Polaczenie: dane pobierane z ~/.snowflake/connections.toml (domyslne polaczenie)
lub ze zmiennej SNOWFLAKE_CONNECTION_NAME.
"""
import os

import great_expectations as gx
import snowflake.connector

TABELA = "SGH.PUBLIC.BAZA_KLIENTOW_WWW"
KOLUMNA = "KOD_POCZTOWY"

# 1. Pobranie danych ze Snowflake do pandas DataFrame
conn = snowflake.connector.connect(
    connection_name=os.getenv("SNOWFLAKE_CONNECTION_NAME", "sfseeurope-us_demo603")
)
df = conn.cursor().execute(f"SELECT * FROM {TABELA}").fetch_pandas_all()
conn.close()
print(f"Wczytano {len(df)} wierszy z {TABELA}")

# 2. Kontekst GX i podpiecie DataFrame jako zrodla danych
context = gx.get_context()  # kontekst tymczasowy (w pamieci)
batch = (
    context.data_sources.add_pandas("sgh")
    .add_dataframe_asset("baza_klientow_www")
    .add_batch_definition_whole_dataframe("caly_df")
    .get_batch(batch_parameters={"dataframe": df})
)

# 3. Definicja oczekiwan dla kodu pocztowego (format polski: NN-NNN)
suite = context.suites.add(gx.ExpectationSuite(name="kod_pocztowy_suite"))
suite.add_expectation(gx.expectations.ExpectColumnToExist(column=KOLUMNA))
suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column=KOLUMNA))
suite.add_expectation(
    gx.expectations.ExpectColumnValuesToMatchRegex(column=KOLUMNA, regex=r"^\d{2}-\d{3}$")
)
suite.add_expectation(
    gx.expectations.ExpectColumnValueLengthsToEqual(column=KOLUMNA, value=6)
)

# 4. Walidacja i raport
wynik = batch.validate(suite, result_format="COMPLETE")

print(f"\nWynik ogolny: {'OK' if wynik.success else 'BLEDY'}\n")
for r in wynik.results:
    typ = r.expectation_config.type
    res = r.result
    print(f"[{'OK ' if r.success else 'ERR'}] {typ}")
    if not r.success and "unexpected_count" in res:
        print(f"      niepoprawnych: {res['unexpected_count']} "
              f"({res.get('unexpected_percent', 0):.2f}%)")
        print(f"      przyklady: {res.get('partial_unexpected_list', [])[:10]}")
